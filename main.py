"""Fetch matching routes and schedule bounded Kubernetes worker Jobs."""

from __future__ import annotations

import argparse
import json
import logging
import sys
import uuid
from pathlib import Path
from typing import Any

from api_client import RouteAPIClient
from k8s_scheduler import KubernetesRouteScheduler, load_kubernetes_config


def load_config(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as file:
        value = json.load(file)
    if not isinstance(value, dict):
        raise ValueError("config root must be a JSON object")
    return value


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--config",
        type=Path,
        default=Path(__file__).with_name("config.json"),
        help="configuration JSON path",
    )
    parser.add_argument(
        "--task-id",
        default="",
        help="stable task ID used to resume an interrupted scheduler",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    app_config = load_config(args.config)
    task_id = args.task_id or uuid.uuid4().hex[:16]

    routes = list(RouteAPIClient(app_config).iter_routes())
    logging.info("task=%s fetched %d routes", task_id, len(routes))
    if not routes:
        return 0

    load_kubernetes_config()
    summary = KubernetesRouteScheduler(app_config, task_id).run(routes)
    logging.info("task=%s summary=%s", task_id, summary)

    if summary.failed:
        return 1
    if summary.aggregation_succeeded is False:
        return 2
    return 0


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        sys.exit(main())
    except Exception:
        logging.exception("route Job scheduling failed")
        sys.exit(3)