import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from app.disk_guard import (
    DiskSpaceCriticalError,
    DiskUsage,
    ensure_long_job_capacity,
    get_disk_status,
)
from app.main import app


class DiskGuardTests(unittest.TestCase):
    def status_for(self, *, used_percent, free_gb):
        total = 100 * 1024**3
        used = int(total * used_percent / 100)
        free = int(free_gb * 1024**3)
        return get_disk_status(
            path=Path(tempfile.gettempdir()),
            usage_provider=lambda _path: DiskUsage(total, used, free),
        )

    def test_ok_warning_and_critical_thresholds(self):
        settings = {
            "UDC_DISK_WARNING_PERCENT": "85",
            "UDC_DISK_CRITICAL_PERCENT": "95",
            "UDC_DISK_MIN_FREE_GB": "1",
        }
        with patch.dict(os.environ, settings):
            self.assertEqual(
                self.status_for(used_percent=70, free_gb=30)["level"], "ok"
            )
            warning = self.status_for(used_percent=90, free_gb=10)
            self.assertEqual(warning["level"], "warning")
            self.assertFalse(warning["critical"])
            critical = self.status_for(used_percent=80, free_gb=0.5)
            self.assertEqual(critical["level"], "critical")
            self.assertIn("minimum_free_gb", critical["critical_reasons"])

    def test_critical_disk_rejects_new_long_jobs(self):
        critical = {
            "level": "critical",
            "used_percent": 98.0,
            "available_gb": 0.2,
            "critical": True,
        }
        with (
            patch("app.disk_guard.get_disk_status", return_value=critical),
            self.assertRaises(DiskSpaceCriticalError),
        ):
            ensure_long_job_capacity()

    def test_health_exposes_disk_without_authentication(self):
        report = {
            "path": "/data",
            "level": "warning",
            "used_percent": 90.0,
            "available_gb": 2.9,
            "warning": True,
            "critical": False,
            "critical_reasons": [],
            "thresholds": {},
        }
        with (
            patch("app.main.get_disk_status", return_value=report),
            TestClient(app) as client,
        ):
            response = client.get("/health")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["disk"]["level"], "warning")

    def test_api_rejects_new_background_research_at_critical_level(self):
        report = {
            "level": "critical",
            "used_percent": 98.0,
            "available_gb": 0.2,
            "critical": True,
        }
        error = DiskSpaceCriticalError(report)
        with (
            patch.dict(os.environ, {"UDC_API_KEY": "test-key"}),
            patch("app.jobs.ensure_long_job_capacity", side_effect=error),
            TestClient(app) as client,
        ):
            response = client.post(
                "/research",
                json={"query": "safe fixture", "limit": 1},
                headers={"X-UDC-API-Key": "test-key"},
            )
        self.assertEqual(response.status_code, 507)
        self.assertEqual(response.json()["detail"]["disk"]["level"], "critical")


if __name__ == "__main__":
    unittest.main()
