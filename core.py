import logging, sys, threading
import os, time
from logging.handlers import RotatingFileHandler
import json
import pika
import datetime

from include.api.submission import Submission

import include.api.api as api
import include.api.config.config as config

CANARY_HEARTBEAT = 8 # in seconds
CLEANUP_DAEMON_HEARTBEAT = 120


def setup_logging(log_directory, island_id):
    os.makedirs(log_directory, exist_ok=True)

    logger = logging.getLogger(f"esit.island.{island_id}")
    logger.setLevel(logging.INFO)
    logger.propagate = False

    if logger.handlers:
        return logger

    formatter = logging.Formatter(
        fmt="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    file_handler = RotatingFileHandler(
        os.path.join(log_directory, f"island_{island_id}.log"),
        maxBytes=10 * 1024 * 1024,
        backupCount=5,
        encoding="utf-8",
    )

    console_handler = logging.StreamHandler(sys.stderr)

    file_handler.setFormatter(formatter)
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

    return logger


def handle_thread_exception(args):
    logger = logging.getLogger(f"esit.{args.thread.name}")
    logger.error(
        "Unhandled exception in thread %s",
        args.thread.name,
        exc_info=(
            args.exc_type,
            args.exc_value,
            args.exc_traceback,
        ),
    )

def connect_to_queue(logger, t_start, max_retries = 5):
    t = t_start
    while True:
        try:
            credentials = pika.PlainCredentials(
                config.rabbitmq_user, config.rabbitmq_password
            )
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(
                    host=config.rabbitmq_host,
                    port=config.rabbitmq_port,
                    credentials=credentials,
                    heartbeat=180,
                    socket_timeout=10,
                )
            )
            channel = connection.channel()
            logger.info("Successfully connected to the queue.")
            break
        except Exception as e:
            t += 1

            if t-t_start > max_retries:
                logger.critical("Can't connect to RabbitMQ. Stopping worker...")
                sys.exit(1)

            logger.error(
                f"Can't connect to RabbitMQ: {e}. "
                f"Trying to reconnect in {2**t} seconds."
            )

            time.sleep(2**t)

    return connection, channel

def canary(logger, device_name):
    while True:
        api.ping(f"island ({str(device_name)})", config.web_url, max(CANARY_HEARTBEAT,1))
        time.sleep(max(CANARY_HEARTBEAT-1,0))

def cleanup_daemon(logger):
    from include.sandbox.manager import SandboxManager
    from kubernetes.client.exceptions import ApiException

    manager = SandboxManager()

    logger.info("Cleanup daemon started.")

    while True:
        try:
            all_pods = manager.list()

            sandboxes = [
                pod for pod in all_pods
                if pod.metadata.name.startswith("esit-sandbox-")
            ]

            completed_sandboxes = [
                pod for pod in sandboxes
                if pod.status.phase in ("Succeeded", "Failed")
            ]

            count_active = len(sandboxes) - len(completed_sandboxes)

            logger.info(
                f"Cleanup status: "
                f"{len(sandboxes)} sandboxes, "
                f"{count_active} non-terminal, "
                f"{len(completed_sandboxes)} completed."
            )

            for pod in completed_sandboxes:
                name = pod.metadata.name

                if pod.metadata.deletion_timestamp is not None:
                    continue

                try:
                    logger.info(
                        f"Removing sandbox {name} "
                        f"(phase: {pod.status.phase}, "
                        f"reason: {pod.status.reason})."
                    )

                    manager.delete(name)

                    logger.info(
                        f"Sandbox {name} deletion requested."
                    )

                except ApiException as e:
                    if e.status == 404:
                        continue

                    logger.exception(
                        f"Failed to remove sandbox {name}."
                    )

        except Exception:
            logger.exception("Cleanup daemon error.")

        time.sleep(CLEANUP_DAEMON_HEARTBEAT)

def main(island_id):
    try:
        logger = setup_logging(
            os.path.join(os.path.dirname(os.path.realpath(__file__)), "logs"), island_id
        )
    except Exception as e:
        print(f"Cannot initialize logger - an exception occurred: {e}")
        return 1

    try:
        from include.sandbox.manager import SandboxManager
        manager = SandboxManager()
    except Exception:
        logger.critical("Sandbox manager initialization unsuccessful.")
        return 1

    try:
        connection, channel = connect_to_queue(logger, t_start=1, max_retries=5)
    except Exception:
        logger.critical("Queue connection unsuccessful.")
        return 1

    try:
        threading.Thread(
            target=canary,
            kwargs={"device_name": island_id, "logger": logger},
            name=f"canary.island.{island_id}",
            daemon=True
        ).start()
    except Exception:
        logger.critical("Canary initialization unsuccessful.")
        return 1

    def callback(ch, method, properties, body):
        pod = None
        try:
            submission = None
            try:
                submission = Submission.from_dict(json.loads(body))

            except (ValueError, TypeError):
                logger.exception("Received invalid submission.")
                ch.basic_nack(
                    delivery_tag=method.delivery_tag,
                    requeue=False,
                )
                return

            except Exception:
                logger.exception("Undefined exception when processing submission.")
                ch.basic_nack(
                    delivery_tag=method.delivery_tag,
                    requeue=False,
                )
                return

            logger.info(f"Received submission {submission.session_id}")

            if not api.ask_for_inout(submission.to_dict()):
                raise RuntimeError(
                    f"Failed to download files for "
                    f"session {submission.session_id}"
                )

            pod = manager.create(
                submission.session_id,
                (submission.exposure_seconds + 120) # exposure time + 2 minutes for build
            )

            logger.info(
                f"Sandbox {submission.sandbox_name} created (sandbox lifetime: {submission.exposure_time} minutes)."
            )

            pod = manager.wait_until_ready(pod, timeout=60)
            logger.info("Sandbox started.")

            manager.upload(pod, submission.problem_id)
            logger.info("Challenge files uploaded.")

            logger.info("Building challenge image...")
            manager.build(pod, submission.problem_id)
            logger.info("Challenge image built.")

            logger.info("Applying sandbox network isolation...")
            pod = manager.isolate(pod)
            logger.info("Sandbox isolation requested.")

            manager.run(pod)
            logger.info("Challenge container started.")

            pod = manager.wait_for_port(
                pod, submission.exposed_port
            )
            logger.info("Challenge port is ready.")

            exposed_port = manager.expose(
                pod, submission.exposed_port
            )
            logger.info(f"Sandbox exposed on port {exposed_port}.")

            pod = manager.set_lifetime(
                pod,
                submission.exposure_seconds
            )
            logger.info(f"Sandbox exposure time updated.")

            created_sandbox_info = {
                "ctf_ready": [
                    {
                        "start_time": datetime.datetime.now(
                            datetime.timezone.utc
                        ).strftime("%Y-%m-%d %H:%M:%S"),
                        "access_url": config.island_url + ":" + str(exposed_port),
                        "session_id": submission.session_id
                    }
                ]
            }

            api.ping(
                f"island ({island_id})",
                config.web_url,
                max(CANARY_HEARTBEAT, 1),
                misc=created_sandbox_info
            )

        except Exception:
            logger.exception(
                f"Submission couldn't be evaluated."
            )

            if pod is not None:
                try:
                    manager.delete(pod.metadata.name)
                except Exception:
                    logger.exception(
                        "Failed to clean up sandbox."
                    )

            ch.basic_nack(
                delivery_tag=method.delivery_tag,
                requeue=False,
            )
        else:
            ch.basic_ack(
                delivery_tag=method.delivery_tag,
            )
            logger.info(
                f"Waiting for sandbox {pod.metadata.name} to finish."
            )
            
            manager.wait_until_finished(
                pod,
                interval=3,
                sleep=connection.sleep
            )
            
            logger.info(
                f"Sandbox {pod.metadata.name} finished. "
                "Worker is available again."
            )

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(
        queue="esit.ctf", on_message_callback=callback, auto_ack=False
    )

    logger.info("Waiting for messages. To exit press CTRL+C")
    channel.start_consuming()
    logger.warning(f"Broker connection closed. ")

    for pod in manager.list():
        print(pod.metadata.name, pod.status.phase)


if __name__ == "__main__":
    islands = []

    try:
        if len(sys.argv) != 2:
            print(f"Usage: {sys.argv[0]} <number_of_jobs>")
            sys.exit(1)

        threading.excepthook = handle_thread_exception
        for i in range(int(sys.argv[1])):
            islands.append(
                threading.Thread(
                    target=main, kwargs={"island_id": i + 1}, name=f"island.{i + 1}"
                )
            )
            islands[i].start()

        threading.Thread(
            target=cleanup_daemon,
            kwargs={"logger": logging.getLogger("esit.island")},
            name=f"cleanupd.island",
            daemon=True
        ).start()

        for island in islands:
            island.join()

    except KeyboardInterrupt:
        logging.getLogger("esit.island").info("Interrupted.")
        try:
            sys.exit(0)
        except SystemExit:
            os._exit(0)

    except Exception:
        logging.getLogger("esit.island").exception(
            "An exception occurred during islands' startup."
        )