"""Kubernetes-safe names for route jobs."""

from __future__ import annotations

import hashlib
import re
import unicodedata

from pypinyin import Style, lazy_pinyin

DNS_NAME_MAX_LENGTH = 63
_INVALID_CHARS = re.compile(r"[^a-z0-9.-]+")
_SEPARATORS = re.compile(r"[-.]+")


def _slugify(value: str, fallback: str) -> str:
    normalized = unicodedata.normalize("NFKC", value).strip()
    transliterated = "-".join(
        part for part in lazy_pinyin(normalized, style=Style.NORMAL) if part
    ).lower()
    slug = _INVALID_CHARS.sub("-", transliterated)
    slug = _SEPARATORS.sub("-", slug).strip("-.")
    return slug or fallback


def build_k8s_job_name(task_id: str, route_id: int | str, route_name: str) -> str:
    """Build a deterministic DNS-label-compatible Job name."""
    route_id_text = _slugify(str(route_id), "0")
    task_slug = _slugify(task_id, "task")[:12].strip("-.") or "task"
    route_slug = _slugify(route_name, "route")
    identity = f"{task_id}\0{route_id}\0{route_name}"
    digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:8]
    suffix = f"-{digest}"
    prefix = f"localmap-{task_slug}-r{route_id_text}-"
    available = DNS_NAME_MAX_LENGTH - len(prefix) - len(suffix)

    if available < 1:
        prefix = f"lm-r{route_id_text[:16]}-"
        available = DNS_NAME_MAX_LENGTH - len(prefix) - len(suffix)

    route_slug = route_slug[:available].rstrip("-.") or "r"
    name = f"{prefix}{route_slug}{suffix}".strip("-.")
    if len(name) > DNS_NAME_MAX_LENGTH:
        raise ValueError("generated Kubernetes Job name exceeds 63 characters")
    return name


def build_label_value(value: str, fallback: str = "unknown") -> str:
    """Apply the project's stricter lowercase label-value convention."""
    return _slugify(value, fallback)[:DNS_NAME_MAX_LENGTH].rstrip("-.") or fallback
