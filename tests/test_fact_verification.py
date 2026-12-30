import json
import os
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from app import storage
from app.crawler import read_page
from app.fact_verification import build_verification_report
from app.main import app


PAGES = {
    "/address": (
        200,
        "<html><title>Object Alpha</title><body>"
        "Object Alpha address: New Street 10</body></html>",
    ),
    "/phone": (
        200,
        "<html><title>Alpha contacts</title><body>"
        "Object Alpha phone: +7 111 111-11-11</body></html>",
    ),
    "/other-object": (
        200,
        "<html><title>Object Beta</title><body>"
        "Object Beta address: Wrong Street 3</body></html>",
    ),
    "/old-address": (
        200,
        "<html><title>Old directory</title><body>"
        "Object Alpha address: Old Street 1</body></html>",
    ),
    "/new-address": (
        200,
        "<html><title>Official update</title><body>"
        "Object Alpha moved to New Street 10</body></html>",
    ),
    "/alternative-address": (
        200,
        "<html><title>Independent source</title><body>"
        "Object Alpha moved to Alternative Street 2</body></html>",
    ),
    "/unavailable": (503, "<html><body>Unavailable</body></html>"),
}


class FixtureResponse:
    def __init__(self, status, body):
        self.status = status
        self.body = body.encode("utf-8")
        self.offset = 0

    def getheader(self, name, default=None):
        headers = {
            "Content-Type": "text/html; charset=utf-8",
            "Content-Encoding": "identity",
            "Content-Length": str(len(self.body)),
        }
        return headers.get(name, default)

    def read(self, size=-1):
        if self.offset >= len(self.body):
            return b""
        if size < 0:
            size = len(self.body) - self.offset
        chunk = self.body[self.offset : self.offset + size]
        self.offset += len(chunk)
        return chunk


class FixtureConnection:
    def __init__(self, path):
        self.path = path

    def request(self, method, path, headers=None):
        self.path = path

    def getresponse(self):
        status, body = PAGES[self.path]
        return FixtureResponse(status, body)

    def close(self):
        return None


def fixture_connection(url):
    from urllib.parse import urlsplit

    return FixtureConnection(urlsplit(url).path)


class FactVerificationTests(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.database_path = Path(self.temporary_directory.name) / "collector.db"
        self.original_database_path = storage.DB_PATH
        storage.DB_PATH = self.database_path
        self.addCleanup(setattr, storage, "DB_PATH", self.original_database_path)
        self.environment = patch.dict(os.environ, {"UDC_API_KEY": "test-key"})
        self.environment.start()
        self.addCleanup(self.environment.stop)
        storage.init_db()
        self.research_id = storage.create_research("fact verification fixture")
        self.record_id = storage.save_extracted_record(
            self.research_id,
            "organization",
            {
                "name": "Object Alpha",
                "address": "New Street 10",
                "phone": "+7 111 111-11-11",
                "contacts": [
                    {"type": "phone", "value": "+7 111 111-11-11"}
                ],
            },
            "https://fixture.test/address",
        )
        for suffix, text in {
            "address": "Object Alpha address: New Street 10",
            "phone": "Object Alpha phone: +7 111 111-11-11",
            "new-address": "Object Alpha moved to New Street 10",
            "alternative-address": "Object Alpha moved to Alternative Street 2",
        }.items():
            storage.save_page_snapshot(
                normalized_url=f"https://fixture.test/{suffix}",
                url=f"https://fixture.test/{suffix}",
                final_url=f"https://fixture.test/{suffix}",
                title="Fixture",
                text=text,
                http_status=200,
                content_type="text/html",
            )
        self.headers = {"X-UDC-API-Key": "test-key"}

    def evidence(self, **overrides):
        payload = {
            "field_path": "data.address",
            "value": "New Street 10",
            "source_url": "https://fixture.test/address",
            "excerpt": "Object Alpha address: New Street 10",
            "checked_at": "2026-10-13T10:00:00+00:00",
            "result": "source_supported",
            "doubt_reason": None,
            "source_accessible": True,
            "source_readable": True,
            "subject_match": True,
            "field_match": True,
            "source_type": "official",
            "publication_date": None,
            "source_updated_at": None,
            "potentially_outdated": False,
        }
        payload.update(overrides)
        return payload

    def post_evidence(self, client, payload, *, record_id=None):
        return client.post(
            f"/research/{self.research_id}/records/"
            f"{record_id or self.record_id}/evidence",
            json=payload,
            headers=self.headers,
        )

    def test_supported_fields_use_different_readable_sources(self):
        with patch("app.crawler.open_public_connection", side_effect=fixture_connection):
            address_page = read_page("https://fixture.test/address")
            phone_page = read_page("https://fixture.test/phone")
        self.assertIn("New Street 10", address_page["text"])
        self.assertIn("+7 111 111-11-11", phone_page["text"])

        with TestClient(app) as client:
            address = self.post_evidence(client, self.evidence())
            phone = self.post_evidence(
                client,
                self.evidence(
                    field_path="data.phone",
                    value="+7 111 111-11-11",
                    source_url="https://fixture.test/phone",
                    excerpt="Object Alpha phone: +7 111 111-11-11",
                    source_type="third_party",
                ),
            )
            report_response = client.get(
                f"/research/{self.research_id}/verification",
                headers=self.headers,
            )

        self.assertEqual(address.status_code, 201, address.text)
        self.assertEqual(phone.status_code, 201, phone.text)
        self.assertEqual(report_response.status_code, 200)
        self.assertEqual(report_response.json()["facts_source_supported"], 2)
        report = build_verification_report(self.research_id)
        self.assertEqual(report["records_checked"], 1)
        self.assertEqual(report["facts_total"], 2)
        self.assertEqual(report["facts_source_supported"], 2)
        self.assertEqual(report["facts_conflicting"], 0)

    def test_unavailable_and_wrong_object_sources_remain_unverified(self):
        with patch("app.crawler.open_public_connection", side_effect=fixture_connection):
            with self.assertRaisesRegex(ValueError, "503"):
                read_page("https://fixture.test/unavailable")
            wrong_page = read_page("https://fixture.test/other-object")
        self.assertIn("Object Beta", wrong_page["text"])

        unavailable = self.evidence(
            source_url="https://fixture.test/unavailable",
            excerpt="",
            result="unverified",
            doubt_reason="Источник вернул HTTP 503",
            source_accessible=False,
            source_readable=False,
            subject_match=None,
            field_match=None,
            source_type="unknown",
        )
        wrong_object = self.evidence(
            source_url="https://fixture.test/other-object",
            excerpt="Object Beta address: Wrong Street 3",
            result="unverified",
            doubt_reason="Страница относится к Object Beta",
            subject_match=False,
            field_match=False,
            source_type="third_party",
        )
        with TestClient(app) as client:
            self.assertEqual(self.post_evidence(client, unavailable).status_code, 201)
            self.assertEqual(self.post_evidence(client, wrong_object).status_code, 201)

        report = build_verification_report(self.research_id)
        self.assertEqual(report["facts_unverified"], 1)
        reasons = set(report["needs_review"][0]["reasons"])
        self.assertIn("source_unavailable", reasons)
        self.assertIn("wrong_subject", reasons)

    def test_old_and_new_addresses_are_reported_as_conflicting(self):
        with patch("app.crawler.open_public_connection", side_effect=fixture_connection):
            old_page = read_page("https://fixture.test/old-address")
            new_page = read_page("https://fixture.test/new-address")
        self.assertIn("Old Street 1", old_page["text"])
        self.assertIn("New Street 10", new_page["text"])

        old_value = self.evidence(
            value="Old Street 1",
            source_url="https://fixture.test/old-address",
            excerpt="Object Alpha address: Old Street 1",
            result="conflicting",
            doubt_reason="Официальный источник сообщает о переезде",
            source_type="third_party",
            source_updated_at="2019-05-01",
            potentially_outdated=True,
        )
        new_value = self.evidence(
            source_url="https://fixture.test/new-address",
            excerpt="Object Alpha moved to New Street 10",
            source_updated_at="2026-10-01",
        )
        with TestClient(app) as client:
            self.post_evidence(client, old_value)
            self.post_evidence(client, new_value)

        report = build_verification_report(self.research_id)
        self.assertEqual(report["facts_total"], 2)
        self.assertEqual(report["facts_conflicting"], 2)
        self.assertEqual(report["facts_source_supported"], 0)
        self.assertTrue(
            any(
                "potentially_outdated" in item["reasons"]
                for item in report["needs_review"]
            )
        )

    def test_explicit_conflict_requires_reason(self):
        payload = self.evidence(result="conflicting", doubt_reason=None)
        with TestClient(app) as client:
            response = self.post_evidence(client, payload)
        self.assertEqual(response.status_code, 400)
        self.assertIn("нужна причина", response.json()["detail"])

    def test_contact_free_and_historical_records_need_no_evidence(self):
        storage.save_extracted_record(
            self.research_id,
            "product",
            {"name": "Contact-free product", "price": 100},
            "https://fixture.test/product",
        )
        report = build_verification_report(self.research_id)
        self.assertEqual(report["records_total"], 2)
        self.assertEqual(report["records_checked"], 0)
        self.assertEqual(report["records_without_evidence"], 2)
        self.assertEqual(report["facts_total"], 0)

    def test_schema_upgrade_keeps_historical_record_without_evidence(self):
        before = storage.get_extracted_records(self.research_id)
        with closing(sqlite3.connect(self.database_path)) as connection, connection:
            connection.execute("DROP TABLE record_fact_evidence")

        storage.init_db()
        storage.init_db()

        self.assertEqual(storage.get_extracted_records(self.research_id), before)
        report = build_verification_report(self.research_id)
        self.assertEqual(report["records_total"], 1)
        self.assertEqual(report["records_without_evidence"], 1)

    def test_identical_evidence_replay_does_not_change_check_time(self):
        with TestClient(app) as client:
            first = self.post_evidence(client, self.evidence())
            before = client.get(
                f"/research/{self.research_id}/records/{self.record_id}/evidence",
                headers=self.headers,
            )
            repeated = self.post_evidence(client, self.evidence())
            listed = client.get(
                f"/research/{self.research_id}/records/{self.record_id}/evidence",
                headers=self.headers,
            )

        self.assertEqual(first.status_code, 201)
        self.assertEqual(repeated.status_code, 200)
        self.assertEqual(first.json()["evidence_id"], repeated.json()["evidence_id"])
        self.assertEqual(listed.json()["count"], 1)
        self.assertEqual(
            listed.json()["evidence"][0]["checked_at"],
            "2026-10-13T10:00:00+00:00",
        )
        self.assertEqual(
            listed.json()["evidence"][0]["updated_at"],
            before.json()["evidence"][0]["updated_at"],
        )
        self.assertTrue(listed.json()["evidence"][0]["is_current"])

    def test_missing_field_is_rejected(self):
        with TestClient(app) as client:
            response = self.post_evidence(
                client,
                self.evidence(field_path="data.missing", value="anything"),
            )
        self.assertEqual(response.status_code, 400)
        self.assertIn("отсутствует", response.json()["detail"])

    def test_nested_object_and_array_field_is_resolved(self):
        payload = self.evidence(
            field_path="data.contacts[0].value",
            value="+7 111 111-11-11",
            source_url="https://fixture.test/phone",
            excerpt="Object Alpha phone: +7 111 111-11-11",
        )
        with TestClient(app) as client:
            response = self.post_evidence(client, payload)
        self.assertEqual(response.status_code, 201, response.text)
        self.assertTrue(response.json()["matches_record_value"])

    def test_mismatched_unverified_value_is_marked_against_record(self):
        payload = self.evidence(
            value="Old Street 1",
            result="unverified",
            doubt_reason="Источник недостаточен",
            field_match=False,
        )
        with TestClient(app) as client:
            response = self.post_evidence(client, payload)
            listed = client.get(
                f"/research/{self.research_id}/records/{self.record_id}/evidence",
                headers=self.headers,
            )
        self.assertEqual(response.status_code, 201, response.text)
        self.assertFalse(response.json()["matches_record_value"])
        item = listed.json()["evidence"][0]
        self.assertEqual(item["record_value"], "New Street 10")
        self.assertFalse(item["matches_record_value"])

    def test_supported_alternative_is_not_reported_as_saved_value_confirmation(self):
        payload = self.evidence(
            value="Alternative Street 2",
            source_url="https://fixture.test/alternative-address",
            excerpt="Object Alpha moved to Alternative Street 2",
        )
        with TestClient(app) as client:
            response = self.post_evidence(client, payload)
        self.assertEqual(response.status_code, 201, response.text)
        self.assertFalse(response.json()["matches_record_value"])

        report = build_verification_report(self.research_id)
        self.assertEqual(report["facts_conflicting"], 1)
        fact = report["facts"][0]
        self.assertEqual(fact["record_value"], "New Street 10")
        self.assertFalse(fact["matches_record_value"])
        self.assertIn("differs_from_record", report["needs_review"][0]["reasons"])

    def test_recheck_replaces_current_result_but_preserves_history(self):
        first_payload = self.evidence(
            result="unverified",
            doubt_reason="Страница временно недоступна",
            source_accessible=False,
            source_readable=False,
            subject_match=None,
            field_match=None,
        )
        second_payload = self.evidence(
            checked_at="2026-10-13T11:00:00+00:00",
        )
        with TestClient(app) as client:
            first = self.post_evidence(client, first_payload)
            second = self.post_evidence(client, second_payload)
            listed = client.get(
                f"/research/{self.research_id}/records/{self.record_id}/evidence",
                headers=self.headers,
            )
        self.assertEqual(first.status_code, 201, first.text)
        self.assertEqual(second.status_code, 201, second.text)
        history = listed.json()["evidence"]
        self.assertEqual(len(history), 2)
        self.assertFalse(history[0]["is_current"])
        self.assertTrue(history[1]["is_current"])
        self.assertEqual(history[1]["supersedes_id"], history[0]["id"])

        report = build_verification_report(self.research_id)
        self.assertEqual(report["evidence_count"], 2)
        self.assertEqual(report["current_evidence_count"], 1)
        self.assertEqual(report["historical_evidence_count"], 1)
        self.assertEqual(report["facts_source_supported"], 1)
        self.assertEqual(report["facts_unverified"], 0)
        self.assertEqual(report["needs_review"], [])

    def test_late_older_check_is_historical_not_current(self):
        newer = self.evidence(checked_at="2026-10-13T11:00:00+00:00")
        delayed_older = self.evidence(
            checked_at="2026-10-13T10:00:00+00:00",
            result="unverified",
            doubt_reason="Более старая проверка не дала подтверждения",
            source_accessible=False,
            source_readable=False,
            subject_match=None,
            field_match=None,
        )
        with TestClient(app) as client:
            latest_response = self.post_evidence(client, newer)
            delayed_response = self.post_evidence(client, delayed_older)
            listed = client.get(
                f"/research/{self.research_id}/records/{self.record_id}/evidence",
                headers=self.headers,
            )

        self.assertEqual(latest_response.status_code, 201, latest_response.text)
        self.assertTrue(latest_response.json()["is_current"])
        self.assertEqual(delayed_response.status_code, 201, delayed_response.text)
        self.assertFalse(delayed_response.json()["is_current"])
        history = listed.json()["evidence"]
        self.assertEqual(len(history), 2)
        self.assertTrue(history[0]["is_current"])
        self.assertFalse(history[1]["is_current"])
        self.assertIsNone(history[1]["supersedes_id"])

        report = build_verification_report(self.research_id)
        self.assertEqual(report["facts_source_supported"], 1)
        self.assertEqual(report["facts_unverified"], 0)
        self.assertEqual(report["current_evidence_count"], 1)
        self.assertEqual(report["historical_evidence_count"], 1)
        self.assertEqual(report["needs_review"], [])

    def test_equal_check_time_uses_conservative_result_priority(self):
        second_record_id = storage.save_extracted_record(
            self.research_id,
            "organization",
            {
                "name": "Object Alpha copy",
                "address": "New Street 10",
            },
            "https://fixture.test/address-copy",
        )
        supported = self.evidence()
        conflicting = self.evidence(
            result="conflicting",
            doubt_reason="Источник одновременно дал противоречивый результат",
        )

        with TestClient(app) as client:
            self.assertEqual(self.post_evidence(client, supported).status_code, 201)
            first_conflict = self.post_evidence(client, conflicting)
            self.assertEqual(first_conflict.status_code, 201, first_conflict.text)
            self.assertTrue(first_conflict.json()["is_current"])

            first_for_copy = self.post_evidence(
                client,
                conflicting,
                record_id=second_record_id,
            )
            delayed_supported = self.post_evidence(
                client,
                supported,
                record_id=second_record_id,
            )
            copy_history = client.get(
                f"/research/{self.research_id}/records/{second_record_id}/evidence",
                headers=self.headers,
            ).json()["evidence"]

        self.assertTrue(first_for_copy.json()["is_current"])
        self.assertFalse(delayed_supported.json()["is_current"])
        current_copy = [item for item in copy_history if item["is_current"]]
        self.assertEqual(len(current_copy), 1)
        self.assertEqual(current_copy[0]["result"], "conflicting")

    def test_independent_current_sources_keep_real_conflict(self):
        matching = self.evidence(source_url="https://fixture.test/address")
        alternative = self.evidence(
            value="Alternative Street 2",
            source_url="https://fixture.test/alternative-address",
            excerpt="Object Alpha moved to Alternative Street 2",
        )
        with TestClient(app) as client:
            self.assertEqual(self.post_evidence(client, matching).status_code, 201)
            self.assertEqual(self.post_evidence(client, alternative).status_code, 201)

        report = build_verification_report(self.research_id)
        self.assertEqual(report["facts_total"], 2)
        self.assertEqual(report["facts_conflicting"], 2)
        self.assertEqual(report["current_evidence_count"], 2)

    def test_conflicting_current_evidence_demotes_verified_record(self):
        record_id = storage.save_extracted_record(
            self.research_id,
            "object",
            {"address": "New Street 10"},
            "https://fixture.test/new-address",
        )
        supported = self.evidence(
            source_url="https://fixture.test/new-address",
            excerpt="Object Alpha moved to New Street 10",
        )
        conflict = self.evidence(
            value="Alternative Street 2",
            source_url="https://fixture.test/alternative-address",
            excerpt="Object Alpha moved to Alternative Street 2",
            result="conflicting",
            doubt_reason="Independent source reports a different address",
        )
        with TestClient(app) as client:
            self.assertEqual(
                self.post_evidence(client, supported, record_id=record_id).status_code,
                201,
            )
            verified = {
                item["id"]: item["review_status"]
                for item in client.get(
                    f"/research/{self.research_id}/records", headers=self.headers
                ).json()["records"]
            }
            self.assertEqual(verified[record_id], "verified")
            self.assertEqual(
                self.post_evidence(client, conflict, record_id=record_id).status_code,
                201,
            )
            after_conflict = {
                item["id"]: item["review_status"]
                for item in client.get(
                    f"/research/{self.research_id}/records", headers=self.headers
                ).json()["records"]
            }
        self.assertEqual(after_conflict[record_id], "partially_verified")
        report = build_verification_report(self.research_id)
        record_facts = [
            item for item in report["facts"] if item["record_id"] == record_id
        ]
        self.assertTrue(record_facts)
        self.assertTrue(all(item["status"] == "conflicting" for item in record_facts))

    def test_legacy_unbound_evidence_on_database_copy_needs_reverification(self):
        evidence_id = "legacy-evidence-1"
        with closing(sqlite3.connect(self.database_path)) as connection, connection:
            connection.execute(
                "UPDATE extracted_records SET review_status = 'verified' WHERE id = ?",
                (self.record_id,),
            )
            connection.execute(
                """
                INSERT INTO record_fact_evidence (
                    id, fingerprint, research_id, record_id, field_path,
                    value_json, record_value_json, matches_record_value,
                    source_url, excerpt, checked_at, verification_result,
                    source_accessible, source_readable, subject_match,
                    field_match, source_type, potentially_outdated, is_current
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, 1, 1, 1, 1, ?, 0, 1)
                """,
                (
                    evidence_id,
                    "legacy-fingerprint-1",
                    self.research_id,
                    self.record_id,
                    "data.address",
                    json.dumps("New Street 10"),
                    json.dumps("New Street 10"),
                    "https://fixture.test/address",
                    "Object Alpha address: New Street 10",
                    "2026-10-01T10:00:00+00:00",
                    "source_supported",
                    "official",
                ),
            )
            before = connection.execute(
                """
                SELECT id, verification_result, excerpt, source_content_hash
                FROM record_fact_evidence WHERE id = ?
                """,
                (evidence_id,),
            ).fetchone()

        copy_path = Path(self.temporary_directory.name) / "historical-copy.db"
        shutil.copy2(self.database_path, copy_path)
        storage.DB_PATH = copy_path
        try:
            storage.init_db()
            report = build_verification_report(self.research_id)
            with closing(sqlite3.connect(copy_path)) as connection:
                after = connection.execute(
                    """
                    SELECT id, verification_result, excerpt, source_content_hash
                    FROM record_fact_evidence WHERE id = ?
                    """,
                    (evidence_id,),
                ).fetchone()
                review_status = connection.execute(
                    "SELECT review_status FROM extracted_records WHERE id = ?",
                    (self.record_id,),
                ).fetchone()[0]
        finally:
            storage.DB_PATH = self.database_path

        self.assertEqual(before, after)
        self.assertEqual(review_status, "needs_review")
        self.assertEqual(report["facts_source_supported"], 0)
        self.assertEqual(report["facts_unverified"], 1)
        self.assertEqual(report["legacy_unbound_evidence_count"], 1)
        self.assertEqual(len(report["legacy_assessments"]), 1)
        assessment = report["legacy_assessments"][0]
        self.assertEqual(assessment["historical_result"], "source_supported")
        self.assertEqual(assessment["status"], "needs_reverification")
        self.assertEqual(assessment["reason"], "missing_source_content_hash")

    def test_future_checked_at_is_rejected(self):
        with TestClient(app) as client:
            response = self.post_evidence(
                client,
                self.evidence(checked_at="2099-01-01T00:00:00+00:00"),
            )
        self.assertEqual(response.status_code, 400)
        self.assertIn("будущем", response.json()["detail"])

    def test_api_is_protected_and_rejects_unsupported_claim(self):
        invalid = self.evidence(subject_match=False)
        with TestClient(app) as client:
            unauthorized = client.get(
                f"/research/{self.research_id}/verification"
            )
            rejected = self.post_evidence(client, invalid)
        self.assertEqual(unauthorized.status_code, 401)
        self.assertEqual(rejected.status_code, 400)
        self.assertIn("не подтверждён", rejected.json()["detail"])


if __name__ == "__main__":
    unittest.main()
