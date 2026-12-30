"""Idempotent ingest-and-merge service for member + claims batches.

Design notes (see README for the long version):
- Tenant-scoped in-memory store (SQLite/Postgres swap-in documented in README).
- Batch-level idempotency: (tenant, source, batch_id) replay is a no-op.
- Conservative identity matching: phone/email + birth year + compatible name.
  A false merge is worse than a missed merge, so weak signals never merge.
- Per-field merge: most recent EVENT time wins, not arrival order, so replaying
  an old batch can never regress newer data.
- No PHI/PII in logs, URLs or error messages: errors carry counts/codes only.
"""
from __future__ import annotations

import hashlib
import json
import re
import threading
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse

app = FastAPI(title="Member Ingest & Merge Service", version="1.0.0")

# --------------------------------------------------------------------------
# Store
# --------------------------------------------------------------------------
_lock = threading.Lock()

# tenant_id -> {
#   "golden": {golden_id: record}, "aliases": {source_member_id: golden_id},
#   "claims": {claim_id: claim}, "batches": {(source, batch_id): counts},
#   "raw_member_records": int,
# }
_tenants: dict[str, dict[str, Any]] = {}

# Tenants known out of the box. A tenant also becomes known after its first
# successful ingest (in production this is a tenant registry table).
KNOWN_TENANTS = {"sunfield"}

GOLDEN_FIELDS = [
    "full_name", "date_of_birth", "gender", "phone", "email", "address",
    "enrollment_status", "plan_id", "coverage_start", "coverage_end",
    "primary_provider", "last_visit_date", "conditions",
    "language_pref", "risk_tier", "open_gaps", "last_contact_outcome",
    "outreach_consent",
]

NICKNAMES = {
    "pat": "patricia", "tricia": "patricia", "bob": "robert", "rob": "robert",
    "bobby": "robert", "bill": "william", "will": "william", "billy": "william",
    "liz": "elizabeth", "beth": "elizabeth", "betty": "elizabeth",
    "mike": "michael", "mick": "michael", "jim": "james", "jimmy": "james",
    "joe": "joseph", "joey": "joseph", "tom": "thomas", "tommy": "thomas",
    "dick": "richard", "rick": "richard", "rich": "richard",
    "kate": "katherine", "katie": "katherine", "kathy": "katherine",
    "peggy": "margaret", "maggie": "margaret", "sue": "susan",
    "suzy": "susan", "dave": "david", "steve": "steven", "chris": "christopher",
    "dan": "daniel", "danny": "daniel", "sam": "samuel", "ben": "benjamin",
    "alex": "alexander", "nick": "nicholas", "tony": "anthony",
    "andy": "andrew", "matt": "matthew", "josh": "joshua", "zach": "zachary",
    "fred": "frederick", "ed": "edward", "ted": "edward", "ned": "edward",
    "al": "albert", "bert": "albert", "larry": "lawrence", "jerry": "gerald",
    "terry": "terence", "ron": "ronald", "don": "donald", "ken": "kenneth",
    "kev": "kevin", "greg": "gregory", "jeff": "jeffrey", "jon": "jonathan",
    "tim": "timothy", "phil": "philip", "ray": "raymond", "walter": "walter",
    "walt": "walter", "arthur": "arthur", "art": "arthur", "harry": "henry",
    "hank": "henry", "jack": "john", "johnny": "john", "charlie": "charles",
    "chuck": "charles", "chas": "charles", "frank": "francis",
    "vicky": "victoria", "tori": "victoria", "deb": "deborah",
    "cindy": "cynthia", "sandy": "sandra", "mandy": "amanda",
    "becky": "rebecca", "vicki": "victoria", "jess": "jessica",
    "jen": "jennifer", "jenny": "jennifer", "angie": "angela",
    "steph": "stephanie", "nikki": "nicole", "kim": "kimberly",
    "pam": "pamela", "barb": "barbara", "carol": "caroline",
    "gail": "abigail", "abby": "abigail", "dottie": "dorothy",
    "dot": "dorothy", "flo": "florence", "bea": "beatrice",
    "jo": "joanne", "josie": "josephine", "millie": "mildred",
    "tilly": "matilda", "hattie": "harriet", "nell": "eleanor",
    "nora": "eleanor", "lena": "eleanor", "gwen": "gwendolyn",
    "winnie": "winifred", "freddie": "frederick", "alfie": "alfred",
    "bertie": "albert", "ernie": "ernest", "herbie": "herbert",
    "sid": "sidney", "stan": "stanley", "len": "leonard", "leo": "leonard",
    "vic": "victor", "gene": "eugene", "mel": "melvin", "sal": "salvatore",
    "dom": "dominic", "vin": "vincent", "vinny": "vincent",
    "gus": "augustus", "ike": "isaac", "abe": "abraham", "sol": "solomon",
    "mo": "morris", "sy": "seymour", "nat": "nathaniel", "nate": "nathaniel",
    "eli": "elijah", "ezra": "ezra", "amos": "amos", "otis": "otis",
}


def _tenant(tenant_id: Optional[str], create: bool = False) -> dict[str, Any]:
    if not tenant_id or not tenant_id.strip():
        raise HTTPException(status_code=401, detail="missing tenant")
    tid = tenant_id.strip()
    if tid not in _tenants:
        if not create and tid not in KNOWN_TENANTS:
            raise HTTPException(status_code=403, detail="unknown tenant")
        _tenants[tid] = {
            "golden": {}, "aliases": {}, "claims": {}, "batches": {},
            "raw_member_records": 0,
        }
    return _tenants[tid]


# --------------------------------------------------------------------------
# Normalisation helpers
# --------------------------------------------------------------------------
def _norm_name(name: Any) -> str:
    if not name:
        return ""
    parts = re.sub(r"[^a-z ]", " ", str(name).lower()).split()
    if parts:
        parts[0] = NICKNAMES.get(parts[0], parts[0])
    return " ".join(parts)


def _norm_phone(phone: Any) -> str:
    digits = re.sub(r"\D", "", str(phone or ""))
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    return digits


def _norm_email(email: Any) -> str:
    return str(email or "").strip().lower()


def _birth_year(dob: Any) -> Optional[int]:
    if not dob:
        return None
    m = re.search(r"(19|20)\d{2}", str(dob))
    return int(m.group(0)) if m else None


def _parse_ts(value: Any) -> datetime:
    """Event time of a record; falls back to epoch so undated data never
    overwrites dated data."""
    if not value:
        return datetime.min.replace(tzinfo=timezone.utc)
    s = str(value).strip().replace("Z", "+00:00")
    for fmt in (None, "%Y-%m-%d", "%Y/%m/%d", "%m/%d/%Y"):
        try:
            dt = datetime.fromisoformat(s) if fmt is None else datetime.strptime(s, fmt)
            return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return datetime.min.replace(tzinfo=timezone.utc)


def _parse_date(value: Any) -> Optional[date]:
    if not value:
        return None
    s = str(value).strip()
    for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%m/%d/%Y"):
        try:
            return datetime.strptime(s[:10], fmt).date()
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).date()
    except ValueError:
        return None


def _record_event_time(rec: dict) -> datetime:
    for key in ("source_updated_at", "updated_at", "last_contact_at",
                "last_updated",
                "event_time", "modified_at", "created_at"):
        if rec.get(key):
            return _parse_ts(rec[key])
    return datetime.min.replace(tzinfo=timezone.utc)


# --------------------------------------------------------------------------
# Identity matching (conservative)
# --------------------------------------------------------------------------
def _names_compatible(a: str, b: str) -> bool:
    if not a or not b:
        return False
    pa, pb = a.split(), b.split()
    if pa[-1] != pb[-1]:  # surname must match
        return False
    fa, fb = pa[0], pb[0]
    return fa == fb or fa.startswith(fb) or fb.startswith(fa)


def _find_match(store: dict, rec: dict) -> Optional[str]:
    """Return golden_id if this record is confidently the same person."""
    name = _norm_name(rec.get("full_name") or rec.get("name"))
    byear = _birth_year(rec.get("date_of_birth") or rec.get("dob"))
    phone = _norm_phone(rec.get("phone"))
    email = _norm_email(rec.get("email"))

    for gid, g in store["golden"].items():
        gname = _norm_name(g["fields"].get("full_name"))
        gyear = _birth_year(g["fields"].get("date_of_birth"))
        gphone = _norm_phone(g["fields"].get("phone"))
        gemail = _norm_email(g["fields"].get("email"))

        # Conflicting contact details veto a merge (false merge is worse).
        if phone and gphone and phone != gphone \
                and email and gemail and email != gemail:
            continue
        # Exact name + exact DOB is strong even without contact details.
        if (name and name == gname and rec.get("date_of_birth")
                and str(rec.get("date_of_birth"))[:10]
                == str(g["fields"].get("date_of_birth") or "")[:10]):
            return gid
        # Phone + birth year + compatible name.
        if (phone and phone == gphone and byear and byear == gyear
                and _names_compatible(name, gname)):
            return gid
        # Email + birth year + compatible name.
        if (email and email == gemail and byear and byear == gyear
                and _names_compatible(name, gname)):
            return gid
        # Phone + email together (both exact) even if DOB missing one side.
        if (phone and phone == gphone and email and email == gemail
                and _names_compatible(name, gname)):
            return gid
    return None


# --------------------------------------------------------------------------
# Merge
# --------------------------------------------------------------------------
def _merge_into(golden: dict, rec: dict, source: str) -> bool:
    """Per-field most-recent-event-time-wins. Returns True if anything changed."""
    event_time = _record_event_time(rec)
    changed = False
    for field in GOLDEN_FIELDS:
        value = rec.get(field)
        if value is None or value == "" or value == []:
            continue
        current_time = golden["field_times"].get(field)
        if current_time is None or event_time >= current_time:
            if golden["fields"].get(field) != value:
                golden["fields"][field] = value
                changed = True
            golden["field_times"][field] = event_time
            golden["provenance"][field] = source
    if source not in golden["sources"]:
        golden["sources"].append(source)
        changed = True
    if event_time > golden["last_event_time"]:
        golden["last_event_time"] = event_time
    return changed



CONSENT_V2_TO_CANONICAL = {"given": "granted", "withdrawn": "revoked",
                           "not_recorded": "unknown"}


def _normalise_record(rec: dict) -> dict:
    """Map schema v1 and v2 member records into one internal shape.

    v2 renames/nests fields and sends partial deltas (only changed fields);
    v1 overlap rows are full records. Both carry source_updated_at, which
    drives per-field newest-wins merge. Consent values map back to the
    canonical v1 vocabulary; risk tier is coerced to int.
    """
    r = dict(rec)
    # v1 aliases
    if not r.get("member_id") and r.get("member_key"):
        r["member_id"] = r["member_key"]
    if r.get("preferred_language") and not r.get("language_pref"):
        r["language_pref"] = r["preferred_language"]
    # v2 nested fields
    contact = r.get("contact") or {}
    if isinstance(contact, dict) and contact.get("phone"):
        r["phone"] = contact["phone"]
    risk = r.get("risk") or {}
    if isinstance(risk, dict) and risk.get("tier") is not None:
        r["risk_tier"] = risk["tier"]
    gaps = r.get("gaps") or {}
    if isinstance(gaps, dict) and gaps.get("open") is not None:
        r["open_gaps"] = gaps["open"]
    last_contact = r.get("last_contact") or {}
    if isinstance(last_contact, dict):
        if last_contact.get("at"):
            r["last_contact_at"] = last_contact["at"]
        if last_contact.get("outcome"):
            r["last_contact_outcome"] = last_contact["outcome"]
    consent = r.get("consent") or {}
    if isinstance(consent, dict):
        outreach = consent.get("outreach") or {}
        if isinstance(outreach, dict) and outreach.get("status"):
            r["outreach_consent"] = CONSENT_V2_TO_CANONICAL.get(
                str(outreach["status"]).lower(), outreach["status"])
    enrollment = r.get("enrollment") or {}
    if isinstance(enrollment, dict) and enrollment.get("status"):
        r["enrollment_status"] = enrollment["status"]
    # Coerce risk tier ("3" -> 3)
    if r.get("risk_tier") is not None:
        try:
            r["risk_tier"] = int(r["risk_tier"])
        except (TypeError, ValueError):
            r.pop("risk_tier", None)
    return r


def _is_claim(rec: dict, source: str) -> bool:
    return source == "claims" or ("claim_id" in rec and "procedure_code" in rec)


def _validate_member(rec: dict) -> bool:
    if not rec.get("member_id"):
        return False
    if rec.get("full_name") or rec.get("name"):
        return True
    # Schema v2 partial delta: only changed fields, no name. Accept when it
    # carries a timestamp and at least one mergeable field.
    changed = [f for f in GOLDEN_FIELDS if rec.get(f) not in (None, "", [])]
    return bool(changed and rec.get("source_updated_at"))


def _validate_claim(rec: dict) -> bool:
    return bool(rec.get("claim_id") and rec.get("member_id")
                and _parse_date(rec.get("service_date")))


# --------------------------------------------------------------------------
# Care gaps
# --------------------------------------------------------------------------
HBA1C_CODES = {"83036"}
BP_CODES = {"99213", "99214"}
WELLNESS_CODES = {"G0438", "G0439"}


def _care_gaps(store: dict, golden_id: str, golden: dict) -> list[str]:
    today = datetime.now(timezone.utc).date()
    conditions = " ".join(str(c).lower()
                           for c in (golden["fields"].get("conditions") or []))
    member_claims = [c for c in store["claims"].values()
                     if store["aliases"].get(str(c.get("member_id"))) == golden_id]
    diagnoses = {str(c.get("diagnosis_code") or "").upper()
                 for c in member_claims}

    def has_recent(codes: set[str], days: int) -> bool:
        cutoff = today - timedelta(days=days)
        return any(str(c.get("procedure_code") or "").upper() in codes
                   and (_parse_date(c.get("service_date")) or date.min) >= cutoff
                   for c in member_claims)

    gaps = []
    if ("diabetes" in conditions or "E11" in diagnoses) \
            and not has_recent(HBA1C_CODES, 365):
        gaps.append("diabetes_hba1c_overdue")
    if ("hypertension" in conditions or "I10" in diagnoses) \
            and not has_recent(BP_CODES, 180):
        gaps.append("hypertension_no_recent_bp")
    if not has_recent(WELLNESS_CODES, 365):
        gaps.append("annual_wellness_due")
    return gaps


def _public_record(store: dict, golden_id: str, golden: dict) -> dict:
    f = golden["fields"]
    last = golden["last_event_time"]
    return {
        "member_id": golden_id,
        "full_name": f.get("full_name"),
        "date_of_birth": f.get("date_of_birth"),
        "gender": f.get("gender"),
        "phone": f.get("phone"),
        "email": f.get("email"),
        "address": f.get("address"),
        "enrollment_status": f.get("enrollment_status"),
        "plan_id": f.get("plan_id"),
        "coverage_start": f.get("coverage_start"),
        "coverage_end": f.get("coverage_end"),
        "primary_provider": f.get("primary_provider"),
        "last_visit_date": f.get("last_visit_date"),
        "conditions": f.get("conditions") or [],
        "language_pref": f.get("language_pref"),
        "risk_tier": f.get("risk_tier"),
        "open_gaps": f.get("open_gaps") or [],
        "last_contact_outcome": f.get("last_contact_outcome"),
        "outreach_consent": f.get("outreach_consent"),
        "sources": sorted(golden["sources"]),
        "source_member_ids": sorted(
            sid for sid, gid in store["aliases"].items() if gid == golden_id),
        "last_updated": (last.isoformat()
                         if last != datetime.min.replace(tzinfo=timezone.utc)
                         else None),
        "care_gaps": _care_gaps(store, golden_id, golden),
    }


# --------------------------------------------------------------------------
# Endpoints
# --------------------------------------------------------------------------
@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/")
def root():
    return {"service": "member-ingest-merge", "status": "ok",
            "docs": "/docs", "health": "/health"}


@app.post("/ingest")
async def ingest(request: Request,
                 x_tenant_id: Optional[str] = Header(default=None)):
    store = _tenant(x_tenant_id, create=True)
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="invalid json")
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="invalid body")

    batch_id = body.get("batch_id")
    source = str(body.get("source") or "unknown")
    records = body.get("records")
    if batch_id is None or not isinstance(records, list):
        raise HTTPException(status_code=400,
                            detail="batch_id and records[] required")

    with _lock:
        key = (source, str(batch_id))
        if key in store["batches"]:
            # Idempotent replay: pure no-op.
            return {"batch_id": batch_id, "source": source,
                    "received": len(records), "inserted": 0, "updated": 0,
                    "duplicates_skipped": len(records), "rejected": 0}

        inserted = updated = duplicates = rejected = 0
        for rec in records:
            if not isinstance(rec, dict):
                rejected += 1
                continue
            rec = _normalise_record(rec)
            if _is_claim(rec, source):
                if not _validate_claim(rec):
                    rejected += 1
                    continue
                cid = str(rec["claim_id"])
                if cid in store["claims"]:
                    duplicates += 1
                    continue
                store["claims"][cid] = rec
                inserted += 1
                continue

            if not _validate_member(rec):
                rejected += 1
                continue

            source_member_id = str(rec["member_id"])
            golden_id = store["aliases"].get(source_member_id)
            if golden_id is None:
                golden_id = _find_match(store, rec)
            if golden_id is None:
                golden_id = source_member_id
                store["golden"][golden_id] = {
                    "fields": {}, "field_times": {}, "provenance": {},
                    "sources": [],
                    "last_event_time": datetime.min.replace(
                        tzinfo=timezone.utc),
                }
                _merge_into(store["golden"][golden_id], rec, source)
                store["aliases"][source_member_id] = golden_id
                inserted += 1
            else:
                store["aliases"][source_member_id] = golden_id
                changed = _merge_into(store["golden"][golden_id], rec, source)
                if changed:
                    updated += 1
                else:
                    duplicates += 1
            store["raw_member_records"] += 1

        result = {"batch_id": batch_id, "source": source,
                  "received": len(records), "inserted": inserted,
                  "updated": updated, "duplicates_skipped": duplicates,
                  "rejected": rejected}
        store["batches"][key] = result
        return result


@app.get("/members/{member_id}")
def get_member(member_id: str,
               x_tenant_id: Optional[str] = Header(default=None)):
    store = _tenant(x_tenant_id)
    with _lock:
        golden_id = store["aliases"].get(member_id, member_id)
        golden = store["golden"].get(golden_id)
        if golden is None:
            raise HTTPException(status_code=404, detail="member not found")
        return _public_record(store, golden_id, golden)


@app.get("/members")
def list_members(limit: int = Query(default=50, ge=1, le=1000),
                 offset: int = Query(default=0, ge=0),
                 x_tenant_id: Optional[str] = Header(default=None)):
    store = _tenant(x_tenant_id)
    with _lock:
        ids = sorted(store["golden"].keys())
        page = ids[offset:offset + limit]
        return {
            "items": [_public_record(store, gid, store["golden"][gid])
                      for gid in page],
            "total": len(ids), "limit": limit, "offset": offset,
        }


@app.get("/stats")
def stats(x_tenant_id: Optional[str] = Header(default=None)):
    store = _tenant(x_tenant_id)
    with _lock:
        golden_count = len(store["golden"])
        raw = store["raw_member_records"]
        duplicate_rate = (1 - golden_count / raw) if raw else 0.0
        return {
            "tenant_id": x_tenant_id.strip(),
            "member_count": golden_count,
            "claim_count": len(store["claims"]),
            "raw_member_records": raw,
            "duplicate_rate": round(duplicate_rate, 6),
        }


@app.exception_handler(HTTPException)
async def http_error(_request: Request, exc: HTTPException):
    # Error bodies carry a code/message only — never record contents.
    return JSONResponse(status_code=exc.status_code,
                        content={"error": exc.detail})
