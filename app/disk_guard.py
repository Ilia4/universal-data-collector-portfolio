from __future__ import annotations

import os
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import NamedTuple

from app import storage

GIB = 1024**3


class DiskUsage(NamedTuple):
    total: int
    used: int
    free: int


class DiskSpaceCriticalError(RuntimeError):
    def __init__(self, report: dict):
        self.report = report
        super().__init__(
            "Недостаточно свободного места для запуска длительного задания: "
            f"занято {report['used_percent']}%, "
            f"свободно {report['available_gb']} ГБ"
        )


def _configured_float(name: str, default: float) -> float:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default
    try:
        value = float(raw_value)
    except ValueError as error:
        raise RuntimeError(f"Некорректное значение {name}") from error
    if not 0 <= value <= 100:
        raise RuntimeError(f"Некорректное значение {name}")
    return value


def get_disk_status(
    *,
    path: str | Path | None = None,
    usage_provider: Callable[[str | Path], DiskUsage] = shutil.disk_usage,
) -> dict:
    warning_percent = _configured_float("UDC_DISK_WARNING_PERCENT", 85.0)
    critical_percent = _configured_float("UDC_DISK_CRITICAL_PERCENT", 95.0)
    minimum_free_gb = _configured_float("UDC_DISK_MIN_FREE_GB", 1.0)
    if warning_percent > critical_percent:
        raise RuntimeError(
            "UDC_DISK_WARNING_PERCENT не может превышать UDC_DISK_CRITICAL_PERCENT"
        )

    checked_path = (
        Path(path or os.getenv("UDC_DISK_PATH") or storage.DB_PATH.parent)
        .expanduser()
        .resolve()
    )
    usage = usage_provider(checked_path)
    used_percent = round((usage.used / usage.total) * 100, 1) if usage.total else 0.0
    available_gb = round(usage.free / GIB, 2)
    critical_reasons: list[str] = []
    if used_percent >= critical_percent:
        critical_reasons.append("critical_percent")
    if available_gb < minimum_free_gb:
        critical_reasons.append("minimum_free_gb")

    if critical_reasons:
        level = "critical"
    elif used_percent >= warning_percent:
        level = "warning"
    else:
        level = "ok"

    return {
        "path": str(checked_path),
        "level": level,
        "used_percent": used_percent,
        "available_gb": available_gb,
        "total_gb": round(usage.total / GIB, 2),
        "warning": level in {"warning", "critical"},
        "critical": level == "critical",
        "critical_reasons": critical_reasons,
        "thresholds": {
            "warning_percent": warning_percent,
            "critical_percent": critical_percent,
            "minimum_free_gb": minimum_free_gb,
        },
    }


def ensure_long_job_capacity() -> dict:
    report = get_disk_status()
    if report["critical"]:
        raise DiskSpaceCriticalError(report)
    return report
