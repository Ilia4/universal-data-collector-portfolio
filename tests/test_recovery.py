import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from app import storage
from app.autonomous_research import create_cycle, get_cycle_state, resume_cycle
from app.main import app
from app.recovery import RecoveryConflictError, diagnose_research, recover_research


def queue_state(*, active=False, lock_job_id=None):
    job_id = lock_job_id or "job-1"
    return {
        "reachable": True,
        "error": None,
        "lock_key": "udc:batch-job:fixture",
        "lock_job_id": lock_job_id,
        "jobs": [
            {
                "job_id": job_id,
                "status": "started" if active else "finished",
                "active": active,
            }
        ],
        "workers": [{"name": "worker-1", "state": "busy", "current_job_id": job_id}]
        if active
        else [],
        "active_job_ids": [job_id] if active else [],
        "active_work": active,
    }


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.database_path = Path(self.temporary_directory.name) / "collector.db"
        self.original_database_path = storage.DB_PATH
        storage.DB_PATH = self.database_path
        self.addCleanup(setattr, storage, "DB_PATH", self.original_database_path)
        storage.init_db()
        self.research_id = storage.create_research("recovery test")
        create_cycle(
            self.research_id,
            [{"query": "fixture query", "reason": "fixture reason"}],
            "fixture round",
            max_rounds=2,
            max_attempts=2,
            max_seconds=86400,
        )

    def age_state(self):
        with closing(sqlite3.connect(self.database_path)) as connection, connection:
            for table in (
                "researches",
                "events",
                "research_batches",
                "autonomous_research_cycles",
                "autonomous_research_rounds",
                "autonomous_research_urls",
            ):
                columns = {
                    row[1] for row in connection.execute(f"PRAGMA table_info({table})")
                }
                for column in ("created_at", "updated_at", "completed_at"):
                    if column in columns:
                        connection.execute(
                            f"UPDATE {table} SET {column} = "
                            "CASE WHEN " + column + " IS NULL THEN NULL "
                            "ELSE datetime('now', '-60 minutes') END"
                        )

    def test_historical_terminal_cycle_dry_run_and_idempotent_recovery(self):
        with closing(sqlite3.connect(self.database_path)) as connection, connection:
            connection.execute("UPDATE research_batches SET status = 'completed'")
            connection.execute(
                """
                UPDATE autonomous_research_cycles
                SET status = 'limit_reached', stop_reason = 'max_search_queries'
                """
            )
            connection.execute("UPDATE researches SET status = 'completed'")
        self.age_state()

        with patch("app.recovery.inspect_queue_state", return_value=queue_state()):
            dry_run = diagnose_research(self.research_id, 30)
            self.assertTrue(dry_run["stuck"])
            self.assertTrue(dry_run["safe_to_recover"])
            self.assertEqual(
                dry_run["proposed_changes"],
                [{"action": "complete_round", "round": 1}],
            )
            result = recover_research(
                self.research_id,
                diagnostic_token=dry_run["diagnostic_token"],
                confirm=True,
                older_than_minutes=30,
            )
            second = diagnose_research(self.research_id, 30)
            repeated = recover_research(
                self.research_id,
                diagnostic_token=second["diagnostic_token"],
                confirm=True,
                older_than_minutes=30,
            )

        self.assertTrue(result["applied"])
        self.assertFalse(repeated["applied"])
        state = get_cycle_state(self.research_id)
        self.assertEqual(state["status"], "limit_reached")
        self.assertEqual(state["rounds"][0]["status"], "completed")
        self.assertEqual(
            storage.get_research(self.research_id)["research"]["status"],
            "limit_reached",
        )
        events = storage.get_research(self.research_id)["events"]
        self.assertEqual(
            sum(
                event["event_type"] == "autonomous_recovery_applied" for event in events
            ),
            1,
        )

    def test_active_rq_job_prevents_false_positive_recovery(self):
        with closing(sqlite3.connect(self.database_path)) as connection, connection:
            connection.execute(
                """
                UPDATE research_batches
                SET status = 'running', attempts = 1, claimed_by_job_id = 'job-1'
                """
            )
        self.age_state()
        with patch(
            "app.recovery.inspect_queue_state", return_value=queue_state(active=True)
        ):
            diagnostic = diagnose_research(self.research_id, 30)
        self.assertTrue(diagnostic["stuck"])
        self.assertFalse(diagnostic["safe_to_recover"])
        self.assertIn("active_rq_job", diagnostic["blockers"])

    def test_crashed_batch_is_recoverable_and_can_resume(self):
        with closing(sqlite3.connect(self.database_path)) as connection, connection:
            batch_id = connection.execute("SELECT id FROM research_batches").fetchone()[
                0
            ]
            connection.execute(
                """
                UPDATE research_batches
                SET status = 'running', attempts = 1, claimed_by_job_id = 'job-1'
                WHERE id = ?
                """,
                (batch_id,),
            )
            connection.execute(
                """
                INSERT INTO autonomous_research_urls (
                    research_id, normalized_url, url, status,
                    round_number, batch_id
                ) VALUES (?, ?, ?, 'reading', 1, ?)
                """,
                (
                    self.research_id,
                    "https://example.test/stale",
                    "https://example.test/stale",
                    batch_id,
                ),
            )
        self.age_state()
        inactive = queue_state(lock_job_id="job-1")
        with (
            patch("app.recovery.inspect_queue_state", return_value=inactive),
            patch("app.recovery.release_observed_lock", return_value=True),
        ):
            dry_run = diagnose_research(self.research_id, 30)
            result = recover_research(
                self.research_id,
                diagnostic_token=dry_run["diagnostic_token"],
                confirm=True,
                older_than_minutes=30,
            )
        self.assertTrue(result["applied"])
        self.assertTrue(result["lock_released"])
        self.assertEqual(result["research_status"], "stopped")
        with closing(sqlite3.connect(self.database_path)) as connection:
            immediate_state = connection.execute(
                """
                SELECT c.status, r.status, ar.status
                FROM autonomous_research_cycles AS c
                JOIN researches AS r ON r.id = c.research_id
                JOIN autonomous_research_rounds AS ar
                  ON ar.research_id = c.research_id
                 AND ar.round_number = c.current_round
                WHERE c.research_id = ?
                """,
                (self.research_id,),
            ).fetchone()
        self.assertEqual(immediate_state, ("stopped", "stopped", "stopped"))
        state = get_cycle_state(self.research_id)
        self.assertEqual(state["status"], "stopped")
        self.assertEqual(storage.get_research(self.research_id)["research"]["status"], "stopped")
        self.assertEqual(state["usage"]["read_error"], 1)
        self.assertEqual(resume_cycle(self.research_id)["status"], "running")

    def test_changed_state_rejects_old_diagnostic_token(self):
        with closing(sqlite3.connect(self.database_path)) as connection, connection:
            connection.execute(
                "UPDATE research_batches SET status = 'running', attempts = 1"
            )
        self.age_state()
        with patch("app.recovery.inspect_queue_state", return_value=queue_state()):
            dry_run = diagnose_research(self.research_id, 30)
            with closing(sqlite3.connect(self.database_path)) as connection, connection:
                connection.execute("UPDATE research_batches SET last_error = 'changed'")
            with self.assertRaises(RecoveryConflictError):
                recover_research(
                    self.research_id,
                    diagnostic_token=dry_run["diagnostic_token"],
                    confirm=True,
                    older_than_minutes=30,
                )

    def test_api_is_protected_and_requires_confirmation(self):
        self.age_state()
        with (
            patch.dict(os.environ, {"UDC_API_KEY": "test-key"}),
            patch("app.recovery.inspect_queue_state", return_value=queue_state()),
            TestClient(app) as client,
        ):
            unauthorized = client.get(f"/research/{self.research_id}/recovery")
            dry_run = client.get(
                f"/research/{self.research_id}/recovery",
                headers={"X-UDC-API-Key": "test-key"},
            )
            not_confirmed = client.post(
                f"/research/{self.research_id}/recovery",
                json={
                    "diagnostic_token": dry_run.json()["diagnostic_token"],
                    "confirm": False,
                    "older_than_minutes": 30,
                },
                    headers={"X-UDC-API-Key": "test-key"},
            )
        self.assertEqual(unauthorized.status_code, 401)
        self.assertEqual(dry_run.status_code, 200)
        self.assertEqual(not_confirmed.status_code, 409)


if __name__ == "__main__":
    unittest.main()
