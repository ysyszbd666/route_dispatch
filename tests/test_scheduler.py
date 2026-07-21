from __future__ import annotations

from types import SimpleNamespace

from k8s_scheduler import KubernetesRouteScheduler


def scheduler_config(concurrency: int = 2) -> dict:
    return {
        "base_url": "http://route-api",
        "api": {
            "query_detail": {"url": "/api/v1/routes/query/{route_id}"},
        },
        "kubernetes": {
            "namespace": "quality",
            "service_account": "route-job-scheduler",
            "concurrency": concurrency,
            "poll_interval_seconds": 0.1,
            "image_pull_secret": "jfrog-secret",
            "worker": {
                "image": "jfrog/worker:latest",
                "command": ["python", "/app/run_route.py"],
                "pvc_claim_name": "localmap-output",
                "output_mount_path": "/workspace",
            },
            "aggregation": {"enabled": False},
        },
    }


class CompletingBatchAPI:
    def __init__(self, fail_route_id: str | None = None) -> None:
        self.jobs: list[SimpleNamespace] = []
        self.created_route_ids: list[str] = []
        self.max_active = 0
        self.fail_route_id = fail_route_id

    def list_namespaced_job(self, namespace: str, label_selector: str):
        for job in self.jobs:
            if getattr(job.status, "succeeded", None) or job.status.conditions:
                continue
            route_id = job.metadata.labels["localmap-route-id"]
            if route_id == self.fail_route_id:
                job.status.conditions = [
                    SimpleNamespace(type="Failed", status="True")
                ]
            else:
                job.status.succeeded = 1
        return SimpleNamespace(items=list(self.jobs))

    def create_namespaced_job(self, namespace: str, body: dict):
        active = sum(
            not getattr(job.status, "succeeded", None) and not job.status.conditions
            for job in self.jobs
        )
        self.max_active = max(self.max_active, active + 1)
        labels = body["metadata"]["labels"]
        self.created_route_ids.append(labels["localmap-route-id"])
        self.jobs.append(
            SimpleNamespace(
                metadata=SimpleNamespace(
                    name=body["metadata"]["name"], labels=labels
                ),
                status=SimpleNamespace(succeeded=None, conditions=[]),
            )
        )


def test_scheduler_never_exceeds_concurrency_and_refills_slots() -> None:
    api = CompletingBatchAPI()
    routes = [{"id": index, "name": f"路线 {index}"} for index in range(1, 6)]
    scheduler = KubernetesRouteScheduler(
        scheduler_config(2), "task-a", batch_api=api, sleep_fn=lambda _: None
    )

    summary = scheduler.run(routes)

    assert summary.total == 5
    assert summary.succeeded == 5
    assert summary.failed == 0
    assert api.max_active == 2
    assert api.created_route_ids == ["1", "2", "3", "4", "5"]


def test_scheduler_counts_failed_job() -> None:
    api = CompletingBatchAPI(fail_route_id="2")
    scheduler = KubernetesRouteScheduler(
        scheduler_config(), "task-a", batch_api=api, sleep_fn=lambda _: None
    )

    summary = scheduler.run(
        [{"id": 1, "name": "正常路线"}, {"id": 2, "name": "失败路线"}]
    )

    assert summary.succeeded == 1
    assert summary.failed == 1


def test_scheduler_recovers_existing_job_without_duplicate_creation() -> None:
    api = CompletingBatchAPI()
    labels = {
        "localmap-task-id": "task-a",
        "localmap-task-type": "worker",
        "localmap-route-id": "1",
    }
    api.jobs.append(
        SimpleNamespace(
            metadata=SimpleNamespace(name="existing", labels=labels),
            status=SimpleNamespace(succeeded=1, conditions=[]),
        )
    )
    scheduler = KubernetesRouteScheduler(
        scheduler_config(), "task-a", batch_api=api, sleep_fn=lambda _: None
    )

    summary = scheduler.run(
        [{"id": 1, "name": "已有路线"}, {"id": 2, "name": "新路线"}]
    )

    assert summary.succeeded == 2
    assert api.created_route_ids == ["2"]


def test_worker_job_preserves_original_name_outside_labels() -> None:
    scheduler = KubernetesRouteScheduler(
        scheduler_config(), "task-a", batch_api=CompletingBatchAPI()
    )

    body = scheduler.build_worker_job({"id": 8, "name": "北京/机场 路线"})
    env = {
        item["name"]: item["value"]
        for item in body["spec"]["template"]["spec"]["containers"][0]["env"]
    }

    assert env["ROUTE_NAME"] == "北京/机场 路线"
    assert env["ROUTE_DETAIL_URL"].endswith("/api/v1/routes/query/8")
    assert body["metadata"]["annotations"]["localmap/route-name"] == "北京/机场 路线"
    assert "北京" not in body["metadata"]["name"]
    assert body["spec"]["template"]["spec"]["volumes"][0][
        "persistentVolumeClaim"
    ]["claimName"] == "localmap-output"
