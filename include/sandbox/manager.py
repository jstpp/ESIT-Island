from pathlib import Path
import subprocess
import tarfile
import tempfile
import time
import os
import math
from datetime import datetime, timezone, timedelta

import yaml
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]

class SandboxManager:

    def __init__(self, namespace="esit-sandboxes"):
        config.load_kube_config(
            config_file=str(ROOT / "setup/kubeconfig")
        )

        self.api = client.CoreV1Api()
        self.namespace = namespace

    def create(self, sandbox_id, lifetime=600):
        template = (
            ROOT / "pods/templates/"
            "gvisor_with_port_exposed.yaml"
        )

        with open(template, encoding="utf-8") as file:
            manifest = yaml.safe_load(file)

        name = f"esit-sandbox-{sandbox_id}"
        manifest["metadata"]["name"] = name

        if type(lifetime) is not int or lifetime <= 0:
            raise ValueError("Lifetime must be a positive integer")

        manifest["spec"]["activeDeadlineSeconds"] = lifetime
        manifest["spec"]["restartPolicy"] = "Never"
        manifest["spec"]["terminationGracePeriodSeconds"] = 5

        manifest["metadata"].setdefault("labels", {})
        manifest["metadata"]["labels"]["esit-sandbox-instance"] = uuid4().hex

        manifest["spec"]["containers"][0]["env"] = [
            {
                "name": "DOCKER_MIRROR_ADDR",
                "value": f"{os.environ['KUBERNETES_GATEWAY']}:5000"
            },
            {
                "name": "DOCKER_BUILDKIT",
                "value": "1"
            }
        ]

        return self.api.create_namespaced_pod(
            namespace=self.namespace,
            body=manifest
        )

    def delete(self, name):
        return self.api.delete_namespaced_pod(
            name=name,
            namespace=self.namespace
        )
    
    def expose(self, pod, port):
        port = int(port)

        if not 1 <= port <= 65535:
            raise ValueError("Invalid port number")

        manifest = {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {
                "name": pod.metadata.name,
                "labels": {
                    "app": "esit-island"
                },
                "ownerReferences": [
                    {
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "name": pod.metadata.name,
                        "uid": pod.metadata.uid
                    }
                ]
            },
            "spec": {
                "type": "NodePort",
                "selector": {
                    "esit-sandbox-instance":
                        pod.metadata.labels["esit-sandbox-instance"]
                },
                "ports": [
                    {
                        "protocol": "TCP",
                        "port": port,
                        "targetPort": port
                    }
                ]
            }
        }

        service = self.api.create_namespaced_service(
            namespace=self.namespace,
            body=manifest
        )

        return service.spec.ports[0].node_port
    
    def isolate(self, pod):
        current = self._live_pod(pod)

        return self.api.patch_namespaced_pod(
            name=current.metadata.name,
            namespace=self.namespace,
            body={
                "metadata": {
                    "resourceVersion":
                        current.metadata.resource_version,
                    "labels": {
                        "phase": "ready"
                    }
                }
            },
            _request_timeout=(5, 10),
        )

    def build(self, pod, problem_id, timeout=300):
        if type(problem_id) is not int or problem_id <= 0:
            raise ValueError("Invalid problem_id")

        gateway = os.environ["KUBERNETES_GATEWAY"]
        image = f"{gateway}:5001/esit/challenge-{problem_id}:latest"

        self._exec(
            pod,
            ["docker", "pull", image],
            timeout=30,
            check=False,
        )

        _, output = self._exec(
            pod,
            [
                "env", "DOCKER_BUILDKIT=1",
                "docker", "build",
                "--network=host",
                "--build-arg", "BUILDKIT_INLINE_CACHE=1",
                "--cache-from", image,
                "-t", "esit-challenge:local",
                "-t", image,
                "-f", f"/workspace/{problem_id}.dockerfile",
                "/workspace",
            ],
            timeout=timeout,
        )

        self._exec(
            pod,
            ["docker", "push", image],
            timeout=120,
        )

        return output

    def run(self, pod, timeout=30):
        _, output = self._exec(
            pod,
            ["docker", "run", "-d", "--network", "host",
             "--name", "challenge", "esit-challenge:local"],
            timeout=timeout,
        )
        return output.strip()

    def upload(self, pod, problem_id, *, input_dir=None, timeout=120):
        if type(problem_id) is not int or problem_id <= 0:
            raise ValueError("Invalid problem_id")

        base = Path(input_dir) if input_dir is not None else (
            ROOT / "include/inout" / str(problem_id)
        )

        source = base / "files"
        dockerfile = source / f"{problem_id}.dockerfile"

        if not source.is_dir() or source.is_symlink():
            raise FileNotFoundError(source)

        if not dockerfile.is_file() or dockerfile.is_symlink():
            raise FileNotFoundError(dockerfile)

        with tempfile.TemporaryFile() as archive:
            with tarfile.open(fileobj=archive, mode="w") as tar:
                tar.add(source, arcname=".", filter=self._tar_filter)

            archive.seek(0)

            self._exec(
                pod,
                ["tar", "--no-same-owner", "--no-same-permissions",
                "-xf", "-", "-C", "/workspace"],
                stdin=archive,
                timeout=timeout
            )
    
    @staticmethod
    def _tar_filter(member):
        if not (member.isfile() or member.isdir()):
            raise ValueError(f"Unsupported archive entry: {member.name}")
        return member

    def wait_until_ready(self, pod, timeout=60):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            current = self._live_pod(pod)
            if current.status.phase == "Running" and any(
                condition.type == "Ready" and condition.status == "True"
                for condition in (current.status.conditions or [])
            ):
                return current
            time.sleep(1)
        raise TimeoutError(f"Docker daemon not ready in {pod.metadata.name}")

    def wait_until_finished(self, pod, interval=3, sleep=time.sleep):
        while True:
            try:
                current = self.api.read_namespaced_pod(
                    name=pod.metadata.name,
                    namespace=self.namespace,
                    _request_timeout=(5, 10)
                )

            except ApiException as e:
                if e.status == 404:
                    return

                raise

            if current.metadata.uid != pod.metadata.uid:
                return

            if current.status.phase in ("Succeeded", "Failed"):
                return

            sleep(interval)

    def wait_for_port(self, pod, port, timeout=30):
        port = int(port)

        if not 1 <= port <= 65535:
            raise ValueError("Invalid port number")

        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            current = self._live_pod(pod)

            if current.status.pod_ip:
                code, output = self._exec(
                    current,
                    [
                        "bash", "-c",
                        'echo > "/dev/tcp/$1/$2"',
                        "port-check",
                        current.status.pod_ip,
                        str(port)
                    ],
                    timeout=5,
                    check=False
                )

                if code == 0:
                    return current

            time.sleep(1)

        raise TimeoutError(
            f"Port {port} is not available in {pod.metadata.name}"
        )

    def status(self, name):
        pod = self.api.read_namespaced_pod(
            name=name,
            namespace=self.namespace
        )

        return pod.status

    def set_lifetime(self, pod, lifetime):
        if type(lifetime) is not int or lifetime <= 0:
            raise ValueError(
                "Lifetime must be a positive integer"
            )

        current = self._live_pod(pod)

        if current.status.start_time is None:
            raise RuntimeError(
                "Sandbox start time is unavailable"
            )

        annotations = current.metadata.annotations or {}

        if "esit.io/expires-at" in annotations:
            if annotations.get("esit.io/lifetime") != str(lifetime):
                raise ValueError(
                    "Sandbox lifetime has already been initialized"
                )

            return current

        now = datetime.now(timezone.utc)

        elapsed = (
            now - current.status.start_time
        ).total_seconds()

        if elapsed < 0:
            raise RuntimeError(
                "Sandbox start time is in the future"
            )

        deadline = math.ceil(elapsed) + lifetime

        previous_deadline = current.spec.active_deadline_seconds

        if (
            previous_deadline is not None
            and deadline > previous_deadline
        ):
            raise TimeoutError(
                "Sandbox preparation timeout exceeded"
            )

        expires_at = current.status.start_time + timedelta(
            seconds=deadline
        )

        return self.api.patch_namespaced_pod(
            name=current.metadata.name,
            namespace=self.namespace,
            body={
                "metadata": {
                    "resourceVersion":
                        current.metadata.resource_version,

                    "annotations": {
                        "esit.io/started-at": now.isoformat(),
                        "esit.io/expires-at": expires_at.isoformat(),
                        "esit.io/lifetime": str(lifetime),
                        "esit.io/preparation-time": str(
                            math.ceil(elapsed)
                        ),
                    },
                },
                "spec": {
                    "activeDeadlineSeconds": deadline
                },
            },
            _request_timeout=(5, 10),
        )

    def list(self):
        return self.api.list_namespaced_pod(
            namespace=self.namespace,
            label_selector="app=esit-island"
        ).items

    def _live_pod(self, pod):
        current = self.api.read_namespaced_pod(
            name=pod.metadata.name,
            namespace=self.namespace,
            _request_timeout=(5, 10),
        )

        if current.metadata.uid != pod.metadata.uid:
            raise RuntimeError("Sandbox identity has changed")

        if current.metadata.deletion_timestamp is not None:
            raise RuntimeError("Sandbox is being deleted")

        if current.status.phase in ("Succeeded", "Failed"):
            raise RuntimeError(
                f"Sandbox has terminated: {current.status.reason}"
            )

        return current

    def _exec(self, pod, command, *, timeout=30,
          stdin=None, check=True):

        self._live_pod(pod)

        args = [
            str(ROOT / "setup/kubectl"),
            "--kubeconfig", str(ROOT / "setup/kubeconfig"),
            "--namespace", self.namespace,
            "exec", pod.metadata.name,
            "-c", "sandbox",
        ]

        if stdin is not None:
            args.append("-i")

        args.extend(["--", *command])

        result = subprocess.run(
            args,
            stdin=stdin if stdin is not None else subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=timeout,
            check=False
        )

        output = result.stdout.decode(
            "utf-8", errors="replace"
        )

        if check and result.returncode != 0:
            raise RuntimeError(
                f"Command failed in {pod.metadata.name} "
                f"(exit code: {result.returncode}):\n{output}"
            )

        return result.returncode, output
