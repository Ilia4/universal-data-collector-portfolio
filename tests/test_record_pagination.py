import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from app import storage
from app.main import app
from app.record_pagination import InvalidCursorError, get_extracted_records_page


class RecordPaginationTests(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.database_path = Path(self.temporary_directory.name) / "collector.db"
        self.original_database_path = storage.DB_PATH
        storage.DB_PATH = self.database_path
        self.addCleanup(setattr, storage, "DB_PATH", self.original_database_path)
        storage.init_db()
        self.research_id = storage.create_research("pagination test")

    def insert_records(self, amount, *, prefix="record"):
        with closing(sqlite3.connect(self.database_path)) as connection, connection:
            for index in range(amount):
                connection.execute(
                    """
                    INSERT INTO extracted_records (
                        id, research_id, record_type, data_json, source_url
                    ) VALUES (?, ?, 'fixture', ?, ?)
                    """,
                    (
                        f"{prefix}-{index:04d}",
                        self.research_id,
                        json.dumps({"index": index}),
                        f"https://example.test/{prefix}/{index}",
                    ),
                )

    def collect_pages(self, limit):
        records = []
        cursor = None
        totals = []
        while True:
            page = get_extracted_records_page(
                self.research_id, limit=limit, cursor=cursor
            )
            records.extend(page["records"])
            totals.append(page["total_count"])
            if not page["has_more"]:
                return records, totals
            cursor = page["next_cursor"]

    def test_zero_one_one_hundred_and_more_than_five_hundred(self):
        empty = get_extracted_records_page(self.research_id)
        self.assertEqual(empty["records"], [])
        self.assertFalse(empty["has_more"])

        self.insert_records(1)
        single = get_extracted_records_page(self.research_id)
        self.assertEqual(single["count"], 1)
        self.assertEqual(single["total_count"], 1)

        other_research = storage.create_research("large page")
        self.research_id = other_research
        self.insert_records(601, prefix="large")
        first = get_extracted_records_page(other_research, limit=500)
        self.assertEqual(first["count"], 500)
        self.assertTrue(first["has_more"])
        second = get_extracted_records_page(
            other_research, limit=500, cursor=first["next_cursor"]
        )
        self.assertEqual(second["count"], 101)
        self.assertFalse(second["has_more"])
        self.assertEqual(
            [item["data"]["index"] for item in first["records"][:100]],
            list(range(100)),
        )

    def test_cursor_snapshot_is_stable_during_insert(self):
        self.insert_records(150)
        first = get_extracted_records_page(self.research_id, limit=100)
        self.insert_records(1, prefix="late")
        second = get_extracted_records_page(
            self.research_id, limit=100, cursor=first["next_cursor"]
        )
        ids = [item["id"] for item in first["records"] + second["records"]]
        self.assertEqual(len(ids), 150)
        self.assertNotIn("late-0000", ids)
        self.assertEqual(first["total_count"], 150)
        self.assertEqual(second["total_count"], 150)
        fresh = get_extracted_records_page(self.research_id, limit=500)
        self.assertEqual(fresh["total_count"], 151)

    def test_invalid_and_cross_research_cursor_are_rejected(self):
        self.insert_records(2)
        first = get_extracted_records_page(self.research_id, limit=1)
        with self.assertRaises(InvalidCursorError):
            get_extracted_records_page(self.research_id, cursor="not-a-cursor")
        other_research = storage.create_research("other")
        with self.assertRaises(InvalidCursorError):
            get_extracted_records_page(other_research, cursor=first["next_cursor"])

    def test_api_is_protected_paginated_and_bounds_limit(self):
        self.insert_records(101)
        with (
            patch.dict(os.environ, {"UDC_API_KEY": "test-key"}),
            TestClient(app) as client,
        ):
            unauthorized = client.get(f"/research/{self.research_id}/records")
            first = client.get(
                f"/research/{self.research_id}/records",
                params={"limit": 100},
                headers={"X-UDC-API-Key": "test-key"},
            )
            invalid = client.get(
                f"/research/{self.research_id}/records",
                params={"cursor": "invalid"},
                headers={"X-UDC-API-Key": "test-key"},
            )
            too_large = client.get(
                f"/research/{self.research_id}/records",
                params={"limit": 501},
                headers={"X-UDC-API-Key": "test-key"},
            )
        self.assertEqual(unauthorized.status_code, 401)
        self.assertEqual(first.status_code, 200)
        self.assertEqual(first.json()["count"], 100)
        self.assertTrue(first.json()["has_more"])
        self.assertEqual(invalid.status_code, 400)
        self.assertEqual(too_large.status_code, 422)


if __name__ == "__main__":
    unittest.main()
