import os
import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from app import storage
from app.autonomous_research import (
    add_cycle_round,
    complete_cycle,
    create_cycle,
    get_cycle_state,
    resume_cycle,
    stop_cycle,
)
from app.batch_runner import run_next_research_batch
from app.batch_scheduler import run_research_batches
from app.main import app


def search_payload(urls):
    return {
        "results": [
            {
                "title": f"Source {index}",
                "url": url,
                "content": "snippet",
                "providers": ["fixture"],
            }
            for index, url in enumerate(urls, start=1)
        ],
        "providers_used": ["fixture"],
        "provider_errors": [],
    }


class AutonomousResearchTests(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.database_path = Path(self.temporary_directory.name) / "collector.db"
        self.original_database_path = storage.DB_PATH
        storage.DB_PATH = self.database_path
        self.addCleanup(setattr, storage, "DB_PATH", self.original_database_path)
        storage.init_db()
        self.research_id = storage.create_research("Find arbitrary objects")

    def start_cycle(self, **overrides):
        arguments = {
            "max_rounds": 3,
            "max_search_queries": 6,
            "max_page_reads": 6,
            "max_new_queries_per_round": 3,
            "max_seconds": 600,
            "max_attempts": 2,
        }
        arguments.update(overrides)
        return create_cycle(
            self.research_id,
            [{"query": "discovery query", "reason": "Find candidates"}],
            "Initial discovery",
            **arguments,
        )

    def test_two_round_cycle_expands_from_first_round_and_is_idempotent(self):
        self.start_cycle(max_rounds=2, max_page_reads=5)
        search_results = {
            "discovery query": [
                "https://example.test/overview-a",
                "https://example.test/overview-b",
            ],
            "Object A details": [
                "https://example.test/overview-a/",
                "https://example.test/object-a",
            ],
            "Object B details": ["https://example.test/object-c"],
        }

        def fake_search(query, _limit):
            return search_payload(search_results[query])

        def fake_read(url):
            return {"url": url, "title": url.rsplit("/", 1)[-1], "text": url}

        with (
            patch("app.collector.search_multi", side_effect=fake_search),
            patch("app.collector.read_page", side_effect=fake_read),
        ):
            first_run = run_research_batches(
                self.research_id, limit=3, max_batches=2, max_attempts=2
            )

            for name, url in (
                ("Object A", "https://example.test/overview-a"),
                ("Object B", "https://example.test/overview-b"),
            ):
                storage.save_extracted_record_with_status(
                    self.research_id, "arbitrary_object", {"name": name}, url
                )

            state_after_first = get_cycle_state(self.research_id)
            self.assertEqual(state_after_first["status"], "awaiting_analysis")
            self.assertEqual(state_after_first["usage"]["read_ok"], 2)

            add_cycle_round(
                self.research_id,
                [
                    {
                        "query": "Object A details",
                        "reason": "Object A was mentioned in the overview",
                    },
                    {
                        "query": "Object B details",
                        "reason": "Object B was mentioned in the overview",
                    },
                ],
                "Verify candidates discovered in round one",
            )
            second_run = run_research_batches(
                self.research_id, limit=3, max_batches=3, max_attempts=2
            )

        storage.save_extracted_record_with_status(
            self.research_id,
            "arbitrary_object",
            {"name": "Object C"},
            "https://example.test/object-c",
        )
        storage.save_extracted_record_with_status(
            self.research_id,
            "arbitrary_object",
            {"name": "Object C"},
            "https://example.test/object-c",
        )

        final_state = get_cycle_state(self.research_id)
        self.assertEqual(first_run["completed_this_run"], 1)
        self.assertEqual(second_run["completed_this_run"], 2)
        self.assertEqual(final_state["status"], "limit_reached")
        self.assertEqual(final_state["stop_reason"], "max_rounds")
        self.assertEqual(final_state["current_round"], 2)
        self.assertEqual(final_state["usage"]["page_reads"], 4)
        self.assertEqual(final_state["usage"]["read_ok"], 4)
        self.assertEqual(final_state["usage"]["new_records"], 3)
        self.assertEqual(final_state["usage"]["existing_records"], 1)
        self.assertEqual(len(final_state["processed_urls"]), 4)
        self.assertEqual(len(storage.get_extracted_records(self.research_id)), 3)
        skipped_events = [
            event
            for event in storage.get_research(self.research_id)["events"]
            if event["event_type"] == "page_skipped"
        ]
        self.assertEqual(len(skipped_events), 1)
        with self.assertRaisesRegex(ValueError, "не готов|максимальный"):
            add_cycle_round(
                self.research_id,
                [{"query": "third round", "reason": "should not run"}],
                "Budget exhausted",
            )

    def test_page_budget_counts_errors_and_never_exceeds_limit(self):
        self.start_cycle(max_rounds=3, max_page_reads=1)
        with (
            patch(
                "app.collector.search_multi",
                return_value=search_payload(
                    ["https://example.test/fails", "https://example.test/skipped"]
                ),
            ),
            patch("app.collector.read_page", side_effect=RuntimeError("fixture")),
        ):
            run_next_research_batch(self.research_id, limit=3, max_attempts=2)

        state = get_cycle_state(self.research_id)
        self.assertEqual(state["status"], "limit_reached")
        self.assertEqual(state["stop_reason"], "max_page_reads")
        self.assertEqual(state["usage"]["page_reads"], 1)
        self.assertEqual(state["usage"]["read_error"], 1)

    def test_stop_resume_and_reasoned_completion(self):
        self.start_cycle()
        stopped = stop_cycle(self.research_id, "operator requested pause")
        self.assertEqual(stopped["status"], "stopped")
        self.assertIsNone(run_next_research_batch(self.research_id))

        resumed = resume_cycle(self.research_id)
        self.assertEqual(resumed["status"], "running")
        with (
            patch("app.collector.search_multi", return_value=search_payload([])),
            patch("app.collector.read_page"),
        ):
            run_next_research_batch(self.research_id)

        waiting = get_cycle_state(self.research_id)
        self.assertEqual(waiting["status"], "awaiting_analysis")
        completed = complete_cycle(self.research_id, "No relevant sources found")
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(completed["stop_reason"], "No relevant sources found")

    def test_search_errors_consume_attempt_budget(self):
        self.start_cycle(max_search_queries=2, max_attempts=2)
        with patch("app.collector.search_multi", side_effect=RuntimeError("fixture")):
            first = run_next_research_batch(
                self.research_id, limit=2, max_attempts=2
            )
            second = run_next_research_batch(
                self.research_id, limit=2, max_attempts=2
            )
        state = get_cycle_state(self.research_id)
        self.assertEqual(first["status"], "failed")
        self.assertEqual(second["status"], "failed")
        self.assertEqual(state["usage"]["search_operations"], 2)
        self.assertEqual(state["status"], "limit_reached")
        self.assertEqual(state["stop_reason"], "max_search_queries")

    def test_last_allowed_search_still_reads_its_results(self):
        self.start_cycle(max_search_queries=1, max_page_reads=2)
        with (
            patch(
                "app.collector.search_multi",
                return_value=search_payload(["https://example.test/final-search"]),
            ),
            patch(
                "app.collector.read_page",
                return_value={
                    "url": "https://example.test/final-search",
                    "title": "Final search",
                    "text": "confirmed content",
                },
            ),
        ):
            result = run_next_research_batch(
                self.research_id, limit=2, max_attempts=1
            )
        state = get_cycle_state(self.research_id)
        self.assertEqual(result["status"], "completed")
        self.assertEqual(state["usage"]["search_operations"], 1)
        self.assertEqual(state["usage"]["page_reads"], 1)
        self.assertEqual(state["usage"]["read_ok"], 1)
        self.assertEqual(state["rounds"][0]["status"], "completed")
        self.assertEqual(state["status"], "limit_reached")
        self.assertEqual(state["stop_reason"], "max_search_queries")

    def test_concurrent_next_round_has_one_winner(self):
        self.start_cycle()
        with patch("app.collector.search_multi", return_value=search_payload([])):
            run_next_research_batch(self.research_id)
        self.assertEqual(get_cycle_state(self.research_id)["status"], "awaiting_analysis")
        barrier = threading.Barrier(2)

        def add_once(index):
            barrier.wait(timeout=5)
            try:
                add_cycle_round(
                    self.research_id,
                    [
                        {
                            "query": f"follow-up {index}",
                            "reason": f"discovered item {index}",
                        }
                    ],
                    f"round plan {index}",
                )
                return "created"
            except ValueError:
                return "conflict"

        with ThreadPoolExecutor(max_workers=2) as executor:
            outcomes = list(executor.map(add_once, range(2)))
        self.assertEqual(sorted(outcomes), ["conflict", "created"])
        state = get_cycle_state(self.research_id)
        self.assertEqual(state["current_round"], 2)
        self.assertEqual(len(state["rounds"]), 2)
        self.assertEqual(len(state["queries"]), 2)

    def test_concurrent_cycle_creation_has_one_winner(self):
        barrier = threading.Barrier(2)

        def create_once(_index):
            barrier.wait(timeout=5)
            try:
                create_cycle(
                    self.research_id,
                    [{"query": "one query", "reason": "one reason"}],
                    "one plan",
                )
                return "created"
            except ValueError:
                return "conflict"

        with ThreadPoolExecutor(max_workers=2) as executor:
            outcomes = list(executor.map(create_once, range(2)))
        self.assertEqual(sorted(outcomes), ["conflict", "created"])
        state = get_cycle_state(self.research_id)
        self.assertEqual(len(state["rounds"]), 1)
        self.assertEqual(len(state["queries"]), 1)

    def test_api_is_protected_and_reports_cycle_state(self):
        payload = {
            "queries": [{"query": "fixture query", "reason": "fixture reason"}],
            "rationale": "fixture plan",
            "max_rounds": 2,
            "max_search_queries": 3,
            "max_page_reads": 4,
            "max_new_queries_per_round": 2,
            "max_seconds": 300,
            "max_attempts": 2,
        }
        with patch.dict(os.environ, {"UDC_API_KEY": "test-key"}):
            with TestClient(app) as client:
                unauthorized = client.get(f"/research/{self.research_id}/cycle")
                created = client.post(
                    f"/research/{self.research_id}/cycle",
                    json=payload,
                    headers={"X-UDC-API-Key": "test-key"},
                )
                state = client.get(
                    f"/research/{self.research_id}/cycle",
                    headers={"X-UDC-API-Key": "test-key"},
                )

        self.assertEqual(unauthorized.status_code, 401)
        self.assertEqual(created.status_code, 201)
        self.assertEqual(state.status_code, 200)
        self.assertEqual(state.json()["limits"]["max_rounds"], 2)

    def test_resume_api_accepts_legacy_request_without_body(self):
        self.start_cycle()
        stop_cycle(self.research_id, "operator pause")

        with patch.dict(os.environ, {"UDC_API_KEY": "test-key"}):
            with TestClient(app) as client:
                response = client.post(
                    f"/research/{self.research_id}/cycle/resume",
                    headers={"X-UDC-API-Key": "test-key"},
                )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["status"], "running")
        self.assertEqual(response.json()["queries"][0]["status"], "pending")
        self.assertEqual(
            storage.get_research(self.research_id)["research"]["status"],
            "running",
        )

    def test_schema_migration_is_repeatable_and_keeps_existing_rows(self):
        existing_id = storage.save_extracted_record(
            self.research_id,
            "legacy",
            {"name": "kept"},
            "https://example.test/kept",
        )
        storage.init_db()
        storage.init_db()
        with closing(sqlite3.connect(self.database_path)) as connection:
            columns = {
                row[1]
                for row in connection.execute("PRAGMA table_info(research_batches)")
            }
            integrity = connection.execute("PRAGMA integrity_check").fetchone()[0]
        self.assertIn("autonomous_round", columns)
        self.assertIn("query_reason", columns)
        self.assertEqual(integrity, "ok")
        self.assertEqual(storage.get_extracted_records(self.research_id)[0]["id"], existing_id)


if __name__ == "__main__":
    unittest.main()
