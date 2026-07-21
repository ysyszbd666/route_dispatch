import re

import pytest

from naming import build_k8s_job_name, build_label_value


VALID_NAME = re.compile(r"^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$")


@pytest.mark.parametrize(
    "route_name",
    [
        "北京/机场 高速测试",
        "Upper CASE Route",
        "route///with   spaces",
        "route_包含_下划线",
        "🚗🚗🚗",
        "...---///",
        "超长路线" * 100,
    ],
)
def test_job_name_is_kubernetes_safe(route_name: str) -> None:
    name = build_k8s_job_name("Task/2026_07", 123, route_name)

    assert len(name) <= 63
    assert VALID_NAME.fullmatch(name)


def test_job_name_is_deterministic() -> None:
    first = build_k8s_job_name("task-a", 9, "北京路线")
    second = build_k8s_job_name("task-a", 9, "北京路线")

    assert first == second


def test_hash_distinguishes_names_with_same_cleaned_slug() -> None:
    slash_name = build_k8s_job_name("task-a", 9, "A/B")
    space_name = build_k8s_job_name("task-a", 9, "A B")

    assert slash_name != space_name


def test_hash_distinguishes_task_ids_with_same_prefix() -> None:
    first = build_k8s_job_name("same-prefix-111", 9, "route")
    second = build_k8s_job_name("same-prefix-222", 9, "route")

    assert first != second


def test_label_value_uses_strict_lowercase_format() -> None:
    label = build_label_value("Task_ID/中文")

    assert len(label) <= 63
    assert VALID_NAME.fullmatch(label)
