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
from app.google_sheets import (
    GoogleSheetsConfigurationError,
    GoogleSheetsExportResult,
    GoogleSheetsPermissionError,
    export_to_google_sheets,
)
from app.main import app


class FakeResponse:
    def __init__(self, status_code, payload):
        self.status_code = status_code
        self._payload = payload

    def json(self):
        return self._payload


class RecordingSheetsSession:
    def __init__(self, *, fail_values=False, existing_titles=None):
        self.calls = []
        self.fail_values = fail_values
        self.existing_titles = existing_titles or ["User Data"]

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))

        if method == "GET":
            return FakeResponse(
                200,
                {
                    "sheets": [
                        {
                            "properties": {
                                "sheetId": index,
                                "title": title,
                            }
                        }
                        for index, title in enumerate(self.existing_titles, start=1)
                    ]
                },
            )

        body = kwargs.get("json", {})
        requests = body.get("requests", [])
        if method == "POST" and requests:
            if "addSheet" in requests[0]:
                return FakeResponse(
                    200,
                    {
                        "replies": [
                            {"addSheet": {"properties": {"sheetId": 987}}}
                        ]
                    },
                )
            if "deleteSheet" in requests[0]:
                return FakeResponse(200, {"replies": [{}]})

        if method == "PUT":
            if self.fail_values:
                return FakeResponse(403, {"error": {"message": "denied"}})
            return FakeResponse(200, {"updatedRows": len(body.get("values", []))})

        raise AssertionError(f"Unexpected request: {method} {url}")


class PermissionDeniedSession:
    def __init__(self):
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        return FakeResponse(403, {"error": {"message": "denied"}})


class GoogleSheetsExporterTests(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.database_path = Path(self.temporary_directory.name) / "collector.db"
        self.original_database_path = storage.DB_PATH
        storage.DB_PATH = self.database_path
        self.addCleanup(setattr, storage, "DB_PATH", self.original_database_path)

        storage.init_db()
        self.research_id = storage.create_research("google sheets export test")
        self.records = [
            (
                "company",
                "https://example.com/company",
                {
                    "name": "=SUM(1,1)",
                    "tags": ["one", "+two"],
                    "details": {"active": True, "employees": 10},
                },
            ),
            (
                "article",
                "https://example.com/article",
                {"title": "@unsafe", "rating": 4.5},
            ),
            (
                "product",
                "https://example.com/product",
                {"name": "Widget", "available": True},
            ),
        ]

        with closing(sqlite3.connect(self.database_path)) as connection, connection:
            for index, (record_type, source_url, data) in enumerate(
                self.records,
                start=1,
            ):
                connection.execute(
                    """
                    INSERT INTO extracted_records (
                        id, research_id, record_type, data_json, source_url
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        f"record-{index}",
                        self.research_id,
                        record_type,
                        json.dumps(data, ensure_ascii=False),
                        source_url,
                    ),
                )

    def _database_snapshot(self):
        with closing(sqlite3.connect(self.database_path)) as connection:
            return connection.execute(
                """
                SELECT id, research_id, record_type, data_json, source_url, created_at
                FROM extracted_records ORDER BY rowid
                """
            ).fetchall()

    def test_exports_raw_values_in_batches_without_overwriting_tabs(self):
        before = self._database_snapshot()
        session = RecordingSheetsSession(
            existing_titles=["User Data", f"UDC {self.research_id}"]
        )

        result = export_to_google_sheets(
            self.research_id,
            "sample_sheet_000000000001",
            session=session,
            max_batch_rows=1,
            max_batch_bytes=100_000,
        )

        self.assertEqual(result.record_count, 3)
        self.assertEqual(result.sheet_id, 987)
        self.assertEqual(result.sheet_title, f"UDC {self.research_id} (2)")
        self.assertEqual(self._database_snapshot(), before)

        add_sheet_calls = [
            call
            for call in session.calls
            if call[0] == "POST"
            and call[2].get("json", {}).get("requests")
            and "addSheet" in call[2]["json"]["requests"][0]
        ]
        self.assertEqual(len(add_sheet_calls), 1)
        properties = add_sheet_calls[0][2]["json"]["requests"][0]["addSheet"][
            "properties"
        ]
        self.assertEqual(properties["title"], result.sheet_title)
        self.assertEqual(properties["gridProperties"]["frozenRowCount"], 1)

        value_calls = [call for call in session.calls if call[0] == "PUT"]
        self.assertEqual(len(value_calls), 4)
        self.assertTrue(
            all(call[2]["params"]["valueInputOption"] == "RAW" for call in value_calls)
        )

        headers = value_calls[0][2]["json"]["values"][0]
        all_rows = [
            row
            for call in value_calls[1:]
            for row in call[2]["json"]["values"]
        ]
        self.assertEqual(len(all_rows), 3)
        self.assertIn("record.id", headers)
        self.assertIn("record.source_url", headers)
        self.assertIn("data.details", headers)
        self.assertEqual(all_rows[0][headers.index("data.name")], "=SUM(1,1)")
        self.assertEqual(
            json.loads(all_rows[0][headers.index("data.tags")]),
            ["one", "+two"],
        )
        self.assertEqual(
            json.loads(all_rows[0][headers.index("data.details")]),
            {"active": True, "employees": 10},
        )
        self.assertEqual(
            all_rows[1][headers.index("record.source_url")],
            "https://example.com/article",
        )
        self.assertFalse(
            any(
                "deleteSheet" in request
                for _, _, kwargs in session.calls
                for request in (kwargs.get("json") or {}).get("requests", [])
            )
        )

    def test_access_error_is_distinct_and_created_tab_is_rolled_back(self):
        denied_session = PermissionDeniedSession()
        with self.assertRaises(GoogleSheetsPermissionError):
            export_to_google_sheets(
                self.research_id,
                "sample_sheet_000000000001",
                session=denied_session,
            )
        self.assertEqual(len(denied_session.calls), 1)

        failing_session = RecordingSheetsSession(fail_values=True)
        with self.assertRaises(GoogleSheetsPermissionError):
            export_to_google_sheets(
                self.research_id,
                "sample_sheet_000000000001",
                session=failing_session,
            )
        self.assertTrue(
            any(
                "deleteSheet" in request
                for _, _, kwargs in failing_session.calls
                for request in (kwargs.get("json") or {}).get("requests", [])
            )
        )

    def test_missing_credentials_are_reported_without_google_request(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(
                GoogleSheetsConfigurationError,
                "не настроена",
            ):
                export_to_google_sheets(
                    self.research_id,
                    "sample_sheet_000000000001",
                )

    def test_api_requires_key_and_maps_google_result(self):
        expected = GoogleSheetsExportResult(
            spreadsheet_id="sample_sheet_000000000001",
            sheet_id=987,
            sheet_title="UDC test",
            url=(
                "https://docs.google.com/spreadsheets/d/"
                "sample_sheet_000000000001/edit#gid=987"
            ),
            record_count=3,
            column_count=9,
        )

        with (
            patch.dict(os.environ, {"UDC_API_KEY": "test-key"}),
            patch("app.main.export_to_google_sheets", return_value=expected),
            TestClient(app) as client,
        ):
            unauthorized = client.post(
                f"/research/{self.research_id}/export/google-sheets",
                json={"spreadsheet_id": "sample_sheet_000000000001"},
            )
            self.assertEqual(unauthorized.status_code, 401)

            exported = client.post(
                f"/research/{self.research_id}/export/google-sheets",
                json={"spreadsheet_id": "sample_sheet_000000000001"},
                headers={"X-UDC-API-Key": "test-key"},
            )
            self.assertEqual(exported.status_code, 200)
            self.assertEqual(exported.json()["rows"], 3)
            self.assertEqual(exported.json()["columns"], 9)
            self.assertEqual(exported.json()["url"], expected.url)


if __name__ == "__main__":
    unittest.main()
