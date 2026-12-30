import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from app import storage
from app.batch_jobs import enqueue_research_batches, run_locked_research_batches


class BatchReliabilityTests(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.database_path = Path(self.temporary_directory.name) / "collector.db"
        self.original_database_path = storage.DB_PATH
        storage.DB_PATH = self.database_path
        self.addCleanup(setattr, storage, "DB_PATH", self.original_database_path)
        storage.init_db()
        self.research_id = storage.create_research("batch reliability")
        storage.add_research_batches(self.research_id, ["fixture query"])

    def test_claim_tracks_rq_owner_and_terminal_state_clears_it(self):
        batch = storage.claim_next_research_batch(
            self.research_id, max_attempts=2, job_id="job-1"
        )
        self.assertEqual(batch["claimed_by_job_id"], "job-1")
        storage.update_research_batch_status(batch["id"], "completed")
        with closing(sqlite3.connect(self.database_path)) as connection:
            owner = connection.execute(
                "SELECT claimed_by_job_id FROM research_batches WHERE id = ?",
                (batch["id"],),
            ).fetchone()[0]
        self.assertIsNone(owner)

    def test_redelivered_old_job_cannot_run_under_new_lock_owner(self):
        with (
            patch("app.batch_jobs.redis_conn.get", return_value=b"new-job"),
            patch("app.batch_jobs.run_research_batches") as run_batches,
            patch("app.batch_jobs.release_batch_lock") as release_lock,
        ):
            result = run_locked_research_batches(
                self.research_id,
                "old-job",
                limit=1,
                max_batches=1,
                max_attempts=2,
            )
        self.assertEqual(result["status"], "superseded")
        run_batches.assert_not_called()
        release_lock.assert_called_once_with(self.research_id, "old-job")

    def test_enqueue_failure_releases_lock_and_preserves_batch(self):
        with (
            patch("app.batch_jobs.ensure_long_job_capacity"),
            patch("app.batch_jobs.redis_conn.set", return_value=True),
            patch("app.batch_jobs.task_queue.enqueue", side_effect=OSError("redis")),
            patch("app.batch_jobs.release_batch_lock") as release_lock,
            self.assertRaises(OSError),
        ):
            enqueue_research_batches(
                self.research_id, limit=1, max_batches=1, max_attempts=2
            )
        release_lock.assert_called_once()
        batches = storage.get_research_batches(self.research_id)
        self.assertEqual(batches[0]["status"], "pending")
        self.assertEqual(batches[0]["attempts"], 0)


if __name__ == "__main__":
    unittest.main()
