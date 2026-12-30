from datetime import date, timedelta

from fastapi.testclient import TestClient

import app as app_module

client = TestClient(app_module.app)
H = {"X-Tenant-Id": "sunfield"}
TODAY = date.today().isoformat()
RECENT = (date.today() - timedelta(days=30)).isoformat()
OLD = (date.today() - timedelta(days=400)).isoformat()


def setup_function():
    app_module._tenants.clear()


def ingest(batch_id, source, records, headers=H):
    return client.post("/ingest", headers=headers,
                       json={"batch_id": batch_id, "source": source,
                             "records": records})


PAT_ENROLL = {
    "member_id": "E100", "full_name": "Patricia Smith",
    "date_of_birth": "1980-05-01", "gender": "F", "phone": "555-010-2233",
    "email": "pat@example.com", "enrollment_status": "active",
    "plan_id": "P1", "updated_at": "2026-12-01T00:00:00Z",
}
PAT_CLINIC = {
    "member_id": "C900", "full_name": "Pat Smith",
    "date_of_birth": "1980-05-01", "phone": "+1 (555) 010-2233",
    "primary_provider": "Dr. Lee", "conditions": ["diabetes", "hypertension"],
    "last_contact_at": "2026-12-20T00:00:00Z",
}


def test_health_no_auth():
    r = client.get("/health")
    assert r.status_code == 200 and r.json() == {"status": "ok"}


def test_missing_and_unknown_tenant():
    assert client.get("/members").status_code == 401
    assert client.get("/members",
                      headers={"X-Tenant-Id": "nope-unknown"}).status_code == 403


def test_ingest_merge_nickname_and_alias_lookup():
    r = ingest("b1", "enrollment", [PAT_ENROLL])
    assert r.json()["inserted"] == 1
    r = ingest("b2", "clinic", [PAT_CLINIC])
    assert r.json()["updated"] == 1

    for mid in ("E100", "C900"):
        m = client.get(f"/members/{mid}", headers=H).json()
        assert m["full_name"] in ("Patricia Smith", "Pat Smith")
        assert m["primary_provider"] == "Dr. Lee"
        assert m["plan_id"] == "P1"
        assert sorted(m["sources"]) == ["clinic", "enrollment"]
    assert client.get("/stats", headers=H).json()["member_count"] == 1


def test_replay_is_noop_and_byte_identical():
    ingest("b1", "enrollment", [PAT_ENROLL])
    before = client.get("/members/E100", headers=H).text
    r = ingest("b1", "enrollment", [PAT_ENROLL])
    body = r.json()
    assert body["duplicates_skipped"] == body["received"] == 1
    assert body["inserted"] == body["updated"] == 0
    assert client.get("/members/E100", headers=H).text == before


def test_bad_records_rejected_individually():
    r = ingest("b1", "enrollment", [PAT_ENROLL, {"full_name": "No Id"},
                                     {"member_id": "X1"}, "junk"])
    body = r.json()
    assert body["inserted"] == 1 and body["rejected"] == 3


def test_old_batch_does_not_regress_newer_data():
    newer = dict(PAT_ENROLL, phone="555-999-0000",
                 updated_at="2026-12-25T00:00:00Z")
    ingest("b1", "enrollment", [newer])
    ingest("b0", "enrollment", [PAT_ENROLL])  # older event time
    m = client.get("/members/E100", headers=H).json()
    assert m["phone"] == "555-999-0000"


def test_care_gaps_and_late_claim_closes_gap():
    ingest("b1", "enrollment", [PAT_ENROLL])
    ingest("b2", "clinic", [PAT_CLINIC])
    gaps = client.get("/members/E100", headers=H).json()["care_gaps"]
    assert "diabetes_hba1c_overdue" in gaps
    assert "hypertension_no_recent_bp" in gaps
    assert "annual_wellness_due" in gaps

    ingest("c1", "claims", [
        {"claim_id": "CL1", "member_id": "C900", "service_date": RECENT,
         "procedure_code": "83036", "diagnosis_code": "E11"},
        {"claim_id": "CL2", "member_id": "E100", "service_date": RECENT,
         "procedure_code": "99213", "diagnosis_code": "I10"},
        {"claim_id": "CL3", "member_id": "E100", "service_date": OLD,
         "procedure_code": "G0439", "diagnosis_code": "Z00"},
    ])
    gaps = client.get("/members/E100", headers=H).json()["care_gaps"]
    assert gaps == ["annual_wellness_due"]


def test_pagination_stats_and_tenant_isolation():
    recs = [dict(PAT_ENROLL, member_id=f"E{i}", full_name=f"Person {i} Test",
                 phone=f"555-000-{i:04d}", email=f"p{i}@example.com")
            for i in range(5)]
    ingest("b1", "enrollment", recs)
    page = client.get("/members?limit=2&offset=2", headers=H).json()
    assert page["total"] == 5 and len(page["items"]) == 2
    assert page["limit"] == 2 and page["offset"] == 2

    stats = client.get("/stats", headers=H).json()
    assert stats["member_count"] == 5 and stats["duplicate_rate"] == 0.0

    other = {"X-Tenant-Id": "other-tenant"}
    ingest("b1", "enrollment", [PAT_ENROLL], headers=other)
    assert client.get("/stats", headers=other).json()["member_count"] == 1
    assert client.get("/members/E0", headers=other).status_code == 404
    assert client.get("/members/UNKNOWN", headers=H).status_code == 404
