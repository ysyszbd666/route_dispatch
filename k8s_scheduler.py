"""Bounded-concurrency Kubernetes Job scheduler."""

from __future__ import annotations

import logging
import time
from collections import deque
from dataclasses import dataclass
from typing import Any

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
from kubernetes.config.config_exception import ConfigException

from naming import build_k8s_job_name, build_label_value

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class SchedulerSummary:
    total: int
    succeeded: int
    failed: int
    aggregation_succeeded: bool | None = None


def load_kubernetes_config() -> None:
    """Use ServiceAccount in Kubernetes and kubeconfig during development."""
    try:
        config.load_incluster_config()
        LOGGER.info("using in-cluster Kubernetes configuration")
    except ConfigException:
        config.load_kube_config()
        LOGGER.info("using local kubeconfig")


def _job_state(job: Any) -> str:
    status = getattr(job, "status", None)
    if status is None:
        return "active"
    if (getattr(status, "succeeded", 0) or 0) > 0:
        return "succeeded"
    for condition in getattr(status, "conditions", None) or []:
        if (
            getattr(condition, "type", None) == "Failed"
            and str(getattr(condition, "status", "")).lower() == "true"
        ):
            return "failed"
    return "active"


class KubernetesRouteScheduler:
    def __init__(
        self,
        app_config: dict[str, Any],
        task_id: str,
        batch_api: client.BatchV1Api | None = None,
        sleep_fn: Any = time.sleep,
    ) -> None:
        self.app_config = app_config
        self.k8s_config = app_config["kubernetes"]
        self.namespace = str(self.k8s_config.get("namespace", "default"))
        self.concurrency = max(1, int(self.k8s_config.get("concurrency", 1)))
        self.poll_interval = max(
            0.1, float(self.k8s_config.get("poll_interval_seconds", 5))
        )
        self.task_id = task_id
        self.task_label = build_label_value(task_id, "task")
        self.batch_api = batch_api or client.BatchV1Api()
        self.sleep_fn = sleep_fn

    def run(self, routes: list[dict[str, Any]]) -> SchedulerSummary:
        route_by_id = {str(route["id"]): route for route in routes}
        pending = deque(route_by_id.values())
        succeeded: set[str] = set()
        failed: set[str] = set()

        while pending or len(succeeded) + len(failed) < len(route_by_id):
            jobs = self._list_task_jobs("worker")
            known_route_ids: set[str] = set()
            active_count = 0

            for job in jobs:
                labels = getattr(job.metadata, "labels", None) or {}
                route_id = str(labels.get("localmap-route-id", ""))
                if route_id not in route_by_id:
                    continue
                known_route_ids.add(route_id)
                state = _job_state(job)
                if state == "succeeded":
                    succeeded.add(route_id)
                elif state == "failed":
                    failed.add(route_id)
                else:
                    active_count += 1

            pending = deque(
                route
                for route in pending
                if str(route["id"]) not in known_route_ids
                and str(route["id"]) not in succeeded
                and str(route["id"]) not in failed
            )

            while pending and active_count < self.concurrency:
                route = pending.popleft()
                self._create_worker_job(route)
                active_count += 1

            LOGGER.info(
                "task=%s total=%d active=%d pending=%d succeeded=%d failed=%d",
                self.task_id,
                len(route_by_id),
                active_count,
                len(pending),
                len(succeeded),
                len(failed),
            )
            if not pending and active_count == 0:
                break
            self.sleep_fn(self.poll_interval)

        aggregation_succeeded: bool | None = None
        aggregation = self.k8s_config.get("aggregation", {})
        if not failed and aggregation.get("enabled", False):
            aggregation_succeeded = self._run_aggregation_job()

        return SchedulerSummary(
            total=len(route_by_id),
            succeeded=len(succeeded),
            failed=len(failed),
            aggregation_succeeded=aggregation_succeeded,
        )

    def _list_task_jobs(self, task_type: str) -> list[Any]:
        selector = (
            f"localmap-task-id={self.task_label},localmap-task-type={task_type}"
        )
        response = self.batch_api.list_namespaced_job(
            namespace=self.namespace, label_selector=selector
        )
        return list(response.items or [])

    def _create_worker_job(self, route: dict[str, Any]) -> None:
        body = self.build_worker_job(route)
        try:
            self.batch_api.create_namespaced_job(namespace=self.namespace, body=body)
        except ApiException as exc:
            if exc.status != 409:
                raise
            LOGGER.warning("worker Job %s already exists", body["metadata"]["name"])

    def build_worker_job(self, route: dict[str, Any]) -> dict[str, Any]:
        worker = self.k8s_config["worker"]
        route_id = str(route["id"])
        route_name = str(route["name"])
        job_name = build_k8s_job_name(self.task_id, route_id, route_name)
        detail_path = str(
            self.app_config["api"]["query_detail"]["url"]
        ).format(route_id=route_id)
        output_mount = str(worker.get("output_mount_path", "/workspace")).rstrip("/")
        labels = {
            "app.kubernetes.io/name": "localmap-worker",
            "localmap-task-id": self.task_label,
            "localmap-route-id": build_label_value(route_id, "0"),
            "localmap-task-type": "worker",
        }
        pod_spec: dict[str, Any] = {
            "restartPolicy": "Never",
            "serviceAccountName": worker.get("service_account", "default"),
            "containers": [
                {
                    "name": "worker",
                    "image": worker["image"],
                    "imagePullPolicy": worker.get("image_pull_policy", "IfNotPresent"),
                    "command": worker.get("command"),
                    "env": [
                        {"name": "TASK_ID", "value": self.task_id},
                        {"name": "ROUTE_ID", "value": route_id},
                        {"name": "ROUTE_NAME", "value": route_name},
                        {
                            "name": "ROUTE_DETAIL_URL",
                            "value": str(self.app_config["base_url"]).rstrip("/")
                            + detail_path,
                        },
                        {
                            "name": "OUTPUT_DIR",
                            "value": f"{output_mount}/{self.task_id}/{route_id}",
                        },
                    ],
                }
            ],
        }
        self._attach_registry_secret(pod_spec)
        self._attach_env_from_secrets(pod_spec, worker)
        self._attach_pvc(pod_spec, worker)
        return {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {
                "name": job_name,
                "namespace": self.namespace,
                "labels": labels,
                "annotations": {"localmap/route-name": route_name},
            },
            "spec": {
                "backoffLimit": int(worker.get("backoff_limit", 1)),
                "activeDeadlineSeconds": int(
                    worker.get("active_deadline_seconds", 3600)
                ),
                "ttlSecondsAfterFinished": int(
                    worker.get("ttl_seconds_after_finished", 86400)
                ),
                "template": {
                    "metadata": {"labels": labels},
                    "spec": pod_spec,
                },
            },
        }

    def _run_aggregation_job(self) -> bool:
        existing = self._list_task_jobs("aggregation")
        if not existing:
            body = self.build_aggregation_job()
            self.batch_api.create_namespaced_job(namespace=self.namespace, body=body)

        while True:
            jobs = self._list_task_jobs("aggregation")
            if jobs:
                state = _job_state(jobs[0])
                if state == "succeeded":
                    return True
                if state == "failed":
                    return False
            self.sleep_fn(self.poll_interval)

    def build_aggregation_job(self) -> dict[str, Any]:
        aggregation = self.k8s_config["aggregation"]
        worker = self.k8s_config["worker"]
        job_name = build_k8s_job_name(
            self.task_id, "aggregate", f"aggregate-{self.task_id}"
        )
        labels = {
            "app.kubernetes.io/name": "localmap-aggregator",
            "localmap-task-id": self.task_label,
            "localmap-route-id": "aggregate",
            "localmap-task-type": "aggregation",
        }
        output_mount = str(worker.get("output_mount_path", "/workspace")).rstrip("/")
        pod_spec: dict[str, Any] = {
            "restartPolicy": "Never",
            "serviceAccountName": aggregation.get("service_account", "default"),
            "containers": [
                {
                    "name": "aggregator",
                    "image": aggregation["image"],
                    "command": aggregation.get("command"),
                    "env": [
                        {"name": "TASK_ID", "value": self.task_id},
                        {
                            "name": "OUTPUT_DIR",
                            "value": f"{output_mount}/{self.task_id}",
                        },
                    ],
                }
            ],
        }
        self._attach_registry_secret(pod_spec)
        self._attach_env_from_secrets(pod_spec, aggregation)
        self._attach_pvc(pod_spec, worker)
        return {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {
                "name": job_name,
                "namespace": self.namespace,
                "labels": labels,
            },
            "spec": {
                "backoffLimit": int(aggregation.get("backoff_limit", 1)),
                "ttlSecondsAfterFinished": int(
                    aggregation.get("ttl_seconds_after_finished", 86400)
                ),
                "template": {
                    "metadata": {"labels": labels},
                    "spec": pod_spec,
                },
            },
        }

    def _attach_registry_secret(self, pod_spec: dict[str, Any]) -> None:
        secret = str(self.k8s_config.get("image_pull_secret", "")).strip()
        if secret:
            pod_spec["imagePullSecrets"] = [{"name": secret}]

    @staticmethod
    def _attach_env_from_secrets(
        pod_spec: dict[str, Any], workload: dict[str, Any]
    ) -> None:
        secret_names = [
            str(name).strip()
            for name in workload.get("env_from_secrets", [])
            if str(name).strip()
        ]
        if secret_names:
            pod_spec["containers"][0]["envFrom"] = [
                {"secretRef": {"name": name}} for name in secret_names
            ]

    @staticmethod
    def _attach_pvc(pod_spec: dict[str, Any], worker: dict[str, Any]) -> None:
        claim_name = str(worker.get("pvc_claim_name", "")).strip()
        if not claim_name:
            return
        mount_path = str(worker.get("output_mount_path", "/workspace"))
        pod_spec["volumes"] = [
            {"name": "localmap-output", "persistentVolumeClaim": {"claimName": claim_name}}
        ]
        pod_spec["containers"][0]["volumeMounts"] = [
            {"name": "localmap-output", "mountPath": mount_path}
        ]
