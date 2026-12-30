# Member Ingest & Merge Service

Idempotent ingest-and-merge API for member and claims batches, built with
FastAPI. It accepts enrollment/clinic member records and claims, resolves the
same person across sources into one golden record, and computes care gaps.

## Run locally

```bash
pip install -r requirements.txt
uvicorn app:app --reload --port 8000
```

Tests:

```bash
pip install pytest httpx
python -m pytest tests/ -q
```

Docker:

```bash
docker build -t ingest-service .
docker run -p 8000:8000 ingest-service
```

Interactive API docs: `GET /docs`.
Health check: `curl http://localhost:8000/health`. Expected response: `{"status": "ok"}`.

## API

All endpoints except `/health` require header `X-Tenant-Id: sunfield`.
Missing tenant → `401`; unknown tenant → `403`. A tenant becomes known after
its first successful ingest (in production this is a tenant registry table).
Data is fully tenant-scoped: no cross-tenant reads.

### `GET /health`
`{"status": "ok"}` — no auth.

### `POST /ingest`
```json
{
  "batch_id": "b1",
  "source": "enrollment",
  "records": [
    {"member_id": "E100", "full_name": "Patricia Smith",
     "date_of_birth": "1980-05-01", "phone": "555-010-2233",
     "email": "pat@example.com", "enrollment_status": "active",
     "updated_at": "2026-12-01T00:00:00Z"}
  ]
}
```
Returns `200 {"batch_id", "source", "received", "inserted", "updated",
"duplicates_skipped", "rejected"}`.

- **Idempotent:** replaying the same `batch_id` + `source` is a no-op —
  `duplicates_skipped = received`, counts and golden records unchanged.
- Bad records are rejected individually; valid records in the batch ingest.
- `source: "claims"` records (`claim_id`, `member_id`, `service_date`,
  `procedure_code`, `diagnosis_code`) ingest as claims, deduplicated by
  `claim_id`.

### `GET /members/{member_id}`
Golden record: merged fields, `sources[]`, `source_member_ids[]`,
`last_updated`, `care_gaps[]`. Any source-specific id resolves to the golden
record. Unknown id → `404`.

Care gaps: `diabetes_hba1c_overdue` (diabetes, no HbA1c `83036` claim in
365 days), `hypertension_no_recent_bp` (hypertension, no `99213`/`99214`
claim in 180 days), `annual_wellness_due` (no `G0438`/`G0439` claim in
365 days). Late-arriving claims close gaps because gaps are computed from
service dates at read time.

### `GET /members?limit=&offset=`
Tenant-scoped pagination: `{"items", "total", "limit", "offset"}`.

### `GET /stats`
`{"tenant_id", "member_count", "claim_count", "raw_member_records",
"duplicate_rate"}` where `duplicate_rate = 1 - golden_records /
raw_member_records`.

## Design decisions

- **Identity matching (conservative):** a false merge is worse than a missed
  merge. Records merge only on strong evidence — exact normalised name +
  exact DOB, or phone/email + birth year + compatible name (nickname-aware:
  Pat ↔ Patricia, Bob ↔ Robert, …). Conflicting phone *and* email veto a
  merge. `member_id` is source-specific, so every source id is kept as an
  alias of the golden record.
- **Idempotency:** batch registry keyed by `(tenant, source, batch_id)`;
  replay returns immediately without touching state, so merged records stay
  byte-identical. Claims dedupe by `claim_id`.
- **Per-field merge + provenance:** most recent *event* time
  (`updated_at` / `last_contact_at`) wins per field, not arrival order, so
  replaying an old batch never regresses newer data. The winning source per
  field is tracked internally; `sources[]` is exposed on the record.
- **Data model:** in-memory tenant-partitioned store for this exercise —
  golden records, alias index, claims by id, batch registry. The same shapes
  map directly to Postgres tables (`golden_members`, `member_aliases`,
  `claims`, `ingest_batches`) with `(tenant_id, …)` primary keys.
- **Tenant isolation / PII:** every read/write is scoped by tenant; error
  bodies contain only a code/message, and request bodies are never logged,
  so no PHI/PII reaches logs, URLs or errors.
- **Testing:** 8 pytest cases cover health, auth, nickname merge, replay
  no-op + byte-identical record, per-record rejection, out-of-order batches,
  care gaps closing on late claims, pagination, stats and tenant isolation.

## What breaks at 5M records/tenant, and trade-offs

Matching is currently a linear scan per record — at 5M members that becomes
blocking indexes on `(tenant, phone)`, `(tenant, email)` and
`(tenant, surname, birth_year)` in Postgres, with the same conservative
rules applied only within a block. Ingest moves behind a queue with
per-tenant partitioning for 100k batches/day; `GET /members/{id}` stays a
primary-key lookup (p95 < 200 ms) with a read cache. Care gaps become a
materialised view refreshed on claim ingest instead of read-time computation.
Cut for this exercise: persistence across restarts, fuzzy/phonetic matching
beyond nicknames, auth beyond tenant header, and audit-trail export — the
provenance data needed for audit is already tracked per field.

## Schema v2 cutover

Ingest accepts both schema v1 and v2 member records during the overlap and
normalises them into one internal shape at the boundary: `member_key` →
`member_id`, `preferred_language` → `language_pref`, `contact.phone` →
`phone`, `risk.tier` → `risk_tier` (coerced to int), `gaps.open` →
`open_gaps`, `last_contact.at/outcome`, `enrollment.status` →
`enrollment_status`, and `consent.outreach.status` mapped back to canonical
consent values (`given` → `granted`, `withdrawn` → `revoked`,
`not_recorded` → `unknown`). V2 records are partial deltas — only changed
fields — so merge is per-field by newest `source_updated_at`, never arrival
order and never v2-always-wins; an older v1 overlap row cannot overwrite
newer v2 data and vice versa. Duplicate deltas are idempotent. All Stage 2
endpoints and the API contract are unchanged; golden records additionally
expose `language_pref`, `risk_tier`, `open_gaps`, `last_contact_outcome`
and `outreach_consent`.
