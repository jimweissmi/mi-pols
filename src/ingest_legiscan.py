r"""
LegiScan ingest — canonical MI roll-call source (Phase 1).

OpenStates v3 has sparse MI *House* roll-call coverage, so the curated DB held only
Senate votes. LegiScan has complete coverage for both chambers, keyed by a stable
`people_id`. This script makes LegiScan the canonical roll-call source: it pulls the
session roster, bills, and roll calls, crosswalks LegiScan legislators onto the existing
OpenStates person spine by (chamber, district), and rebuilds the curated
person / bill / vote_event / vote_cast tables (Parquet + SQLite).

It mirrors the conventions of ingest_mi_votes.py (raw-JSON cache, resume-safe,
rate-limit retry/backoff, run.lock) and reuses that module's pure helpers by import;
it makes no changes to that file.

    python src\ingest_legiscan.py --max-bills 15

Requires LEGISCAN_API_KEY in .env (free at legiscan.com/legiscan; 30k queries/month).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import requests
from dotenv import load_dotenv

# Reuse the pure helpers from the OpenStates ingest (import-safe: all its logic is
# gated behind `if __name__ == "__main__"`). Running this file as a script puts src/
# on sys.path[0], so a bare module import resolves.
from ingest_mi_votes import (  # noqa: E402
    coalesce,
    now_utc_iso,
    stable_id,
    safe_filename,
    parse_date_yyyy_mm_dd,
    append_line,
    load_people_from_cache,
    build_person_table,
    write_parquet,
    PERSON_COLS,
    PROJECT_ROOT,
    CURATED_DIR,
    DB_PATH,
)


# =============================
# CONFIG
# =============================
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "legiscan"
CHANGE_HASH_CACHE = RAW_DIR / "change_hash_cache.json"
LOCK_PATH = PROJECT_ROOT / "data" / "run.lock"

LEGISCAN_BASE = "https://api.legiscan.com/"
STATE = "MI"

# LegiScan free tier is 30k queries/month with no strict per-second cap documented.
# Stay polite; getRollCall fan-out can be large.
SLEEP_SECS = 0.6
MAX_RETRIES = 5

DEFAULT_MAX_BILLS = 25

# LegiScan role_id: 1 = Representative (House/lower), 2 = Senator (Senate/upper).
ROLE_TO_CHAMBER = {1: "lower", 2: "upper"}

# LegiScan vote_id semantics: 1=Yea, 2=Nay, 3=Not Voting, 4=Absent.
VOTE_ID_TO_POSITION = {1: "yes", 2: "no", 3: "not_voting", 4: "absent"}


# =============================
# HELPERS
# =============================
def ensure_dirs() -> None:
    for kind in ("session_list", "session_people", "master_list", "bill", "roll_call"):
        (RAW_DIR / kind).mkdir(parents=True, exist_ok=True)
    CURATED_DIR.mkdir(parents=True, exist_ok=True)
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)


def save_raw_json(kind: str, label: str, obj: Dict[str, Any]) -> Path:
    day = datetime.now().strftime("%Y-%m-%d")
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = RAW_DIR / kind / day
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{ts}__{safe_filename(label)}.json"
    path.write_text(json.dumps(obj, indent=2), encoding="utf-8")
    return path


def _raw_cache_lookup(kind: str, label: str) -> Optional[dict]:
    """Resume-safe: return the newest saved JSON matching *__<label>.json, or None."""
    base = RAW_DIR / kind
    if not base.exists():
        return None
    matches = list(base.rglob(f"*__{safe_filename(label)}.json"))
    if not matches:
        return None
    newest = max(matches, key=lambda p: p.stat().st_mtime)
    try:
        return json.loads(newest.read_text(encoding="utf-8"))
    except Exception:
        return None


def load_change_hash_cache() -> Dict[str, str]:
    if CHANGE_HASH_CACHE.exists():
        try:
            return json.loads(CHANGE_HASH_CACHE.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def save_change_hash_cache(cache: Dict[str, str]) -> None:
    CHANGE_HASH_CACHE.parent.mkdir(parents=True, exist_ok=True)
    CHANGE_HASH_CACHE.write_text(json.dumps(cache, indent=2), encoding="utf-8")


def acquire_lock() -> None:
    if LOCK_PATH.exists():
        age_sec = time.time() - LOCK_PATH.stat().st_mtime
        raise RuntimeError(
            f"Lock file exists: {LOCK_PATH} (age ~{int(age_sec)}s). "
            "Aborting to prevent overlap (delete it manually if a prior run died)."
        )
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    LOCK_PATH.write_text(now_utc_iso(), encoding="utf-8")


def release_lock() -> None:
    try:
        if LOCK_PATH.exists():
            LOCK_PATH.unlink()
    except Exception:
        pass


def district_number(district: Optional[str]) -> Optional[str]:
    """LegiScan 'HD-005' / 'SD-012' (or bare '5') -> bare integer string '5' / '12'."""
    if not district:
        return None
    digits = re.sub(r"\D", "", str(district))
    if digits == "":
        return None
    return str(int(digits))  # strip leading zeros


# =============================
# API CLIENT
# =============================
@dataclass
class LegiScanClient:
    api_key: str

    def get(self, op: str, params: Dict[str, Any]) -> Dict[str, Any]:
        """Call a LegiScan operation. Raises on API-level `status == "ERROR"`."""
        q = {"key": self.api_key, "op": op}
        q.update(params)

        last_status = None
        last_text = None
        for attempt in range(1, MAX_RETRIES + 1):
            resp = requests.get(LEGISCAN_BASE, params=q, timeout=60)
            last_status = resp.status_code
            last_text = (resp.text or "")[:500]

            if resp.status_code == 429:
                ra = resp.headers.get("Retry-After")
                try:
                    wait = int(float(ra)) + 1 if ra else 65
                except ValueError:
                    wait = 65
                time.sleep(wait)
                continue

            if resp.status_code in (500, 502, 503, 504):
                time.sleep(min(30, (2 ** attempt) * 0.75))
                continue

            resp.raise_for_status()
            payload = resp.json()

            # LegiScan wraps everything in {"status": "OK"|"ERROR", ...}
            if isinstance(payload, dict) and payload.get("status") == "ERROR":
                alert = (payload.get("alert") or {}).get("message", "")
                raise RuntimeError(f"LegiScan ERROR for op={op} params={params}: {alert}")
            return payload

        raise RuntimeError(
            f"Failed after {MAX_RETRIES} retries: op={op} "
            f"(last_status={last_status}, last_body_snip={last_text!r})"
        )


# =============================
# FETCHERS
# =============================
def pick_current_session(client: LegiScanClient) -> Dict[str, Any]:
    payload = client.get("getSessionList", {"state": STATE})
    save_raw_json("session_list", f"{STATE}_sessions", payload)
    sessions = payload.get("sessions") or []
    if not sessions:
        raise RuntimeError(f"No LegiScan sessions returned for state={STATE}")
    # Prefer regular sessions (special == 0); pick the most recent by year_start.
    regular = [s for s in sessions if not s.get("special")]
    pool = regular or sessions
    chosen = max(pool, key=lambda s: (s.get("year_start", 0), s.get("session_id", 0)))
    return chosen


def fetch_session_people(client: LegiScanClient, session_id: int) -> List[Dict[str, Any]]:
    payload = client.get("getSessionPeople", {"id": session_id})
    save_raw_json("session_people", f"session_{session_id}_people", payload)
    sp = payload.get("sessionpeople") or {}
    return sp.get("people") or []


def fetch_master_list_raw(client: LegiScanClient, session_id: int) -> List[Dict[str, Any]]:
    payload = client.get("getMasterListRaw", {"id": session_id})
    save_raw_json("master_list", f"session_{session_id}_masterlistraw", payload)
    ml = payload.get("masterlist") or {}
    # masterlist is keyed by index; a "session" meta entry is mixed in — skip it.
    bills = []
    for k, v in ml.items():
        if k == "session" or not isinstance(v, dict):
            continue
        if "bill_id" in v:
            bills.append(v)
    return bills


def fetch_bill(client: LegiScanClient, bill_id: int) -> Dict[str, Any]:
    cached = _raw_cache_lookup("bill", f"bill_{bill_id}")
    if cached is not None:
        return (cached.get("bill") or cached)
    payload = client.get("getBill", {"id": bill_id})
    save_raw_json("bill", f"bill_{bill_id}", payload)
    return payload.get("bill") or {}


def fetch_roll_call(client: LegiScanClient, roll_call_id: int) -> Dict[str, Any]:
    cached = _raw_cache_lookup("roll_call", f"rollcall_{roll_call_id}")
    if cached is not None:
        return (cached.get("roll_call") or cached)
    payload = client.get("getRollCall", {"id": roll_call_id})
    save_raw_json("roll_call", f"rollcall_{roll_call_id}", payload)
    return payload.get("roll_call") or {}


# =============================
# TRANSFORMS
# =============================
def build_legiscan_person_index(session_people: List[Dict[str, Any]]) -> Dict[int, Dict[str, Any]]:
    """people_id -> normalized {name, party, chamber, district_number}."""
    idx: Dict[int, Dict[str, Any]] = {}
    for p in session_people:
        pid = p.get("people_id")
        if pid is None:
            continue
        chamber = ROLE_TO_CHAMBER.get(p.get("role_id"))
        if chamber is None:
            role = (p.get("role") or "").lower()
            chamber = "lower" if role.startswith("rep") else ("upper" if role.startswith("sen") else None)
        idx[pid] = {
            "people_id": pid,
            "name": coalesce(p.get("name"), p.get("last_name")),
            "party": p.get("party"),
            "chamber": chamber,
            "district_number": district_number(p.get("district")),
        }
    return idx


# person schema = OpenStates spine columns + the LegiScan crosswalk key. Pinned so the
# column order can't drift depending on which branch appended rows.
PERSON_CROSSWALK_COLS = PERSON_COLS + ["external_legiscan_person_id"]


class EmptySpineError(RuntimeError):
    """Raised when the OpenStates person spine is missing or empty."""


def build_person_table_with_crosswalk(
    openstates_people: List[Dict[str, Any]],
    ls_person_index: Dict[int, Dict[str, Any]],
    allow_missing_spine: bool = False,
) -> Tuple[pd.DataFrame, Dict[int, str]]:
    """
    person = OpenStates spine (reuses build_person_table) enriched with
    external_legiscan_person_id via (chamber, district) match; LegiScan-only people appended.

    Returns (person_df, ls_people_id -> internal person_id map).

    Raises EmptySpineError when the spine is empty unless allow_missing_spine=True.
    An empty spine is almost always a missing raw cache (data/raw/ is git-ignored), and
    it used to degrade *silently*: every LegiScan legislator fell through to the
    "no OpenStates match" branch, producing a person table with no OpenStates ids, no
    source_url, and no given/family names. Failing loudly beats publishing that.
    """
    if not openstates_people and not allow_missing_spine:
        raise EmptySpineError(
            "OpenStates person spine is empty — refusing to build a person table with no "
            "spine (it would drop OpenStates ids, source_url, and given/family names).\n"
            "The raw cache under data/raw/openstates_v3/people/ is git-ignored, so a fresh "
            "clone has none. Populate it first:\n"
            "    python src\\ingest_mi_votes.py --refresh-people\n"
            "Or pass --allow-missing-spine to build a LegiScan-only person table on purpose."
        )

    person_df = build_person_table(openstates_people).copy()
    person_df["external_legiscan_person_id"] = pd.NA

    # Index OpenStates rows by (chamber, district_number) for the crosswalk.
    os_by_key: Dict[Tuple[str, str], int] = {}
    for i, row in person_df.iterrows():
        dn = district_number(row.get("district_label"))
        ch = row.get("chamber")
        if ch and dn:
            os_by_key[(ch, dn)] = i  # last-write-wins; districts are unique per chamber

    ls_to_internal: Dict[int, str] = {}
    retrieved_at = now_utc_iso()
    appended_rows = []

    for pid, info in ls_person_index.items():
        key = (info["chamber"], info["district_number"]) if info["chamber"] and info["district_number"] else None
        if key is not None and key in os_by_key:
            ridx = os_by_key[key]
            person_df.at[ridx, "external_legiscan_person_id"] = str(pid)
            ls_to_internal[pid] = person_df.at[ridx, "person_id"]
        else:
            # LegiScan legislator with no OpenStates match — append so their casts resolve.
            # Keyed on the LegiScan people_id, so the id survives reruns. (If this person
            # later gains an OpenStates match they re-key onto the spine id — a one-time
            # change, not per-run churn.)
            internal_id = stable_id("person", "legiscan", pid)
            ls_to_internal[pid] = internal_id
            appended_rows.append(
                {
                    "person_id": internal_id,
                    "external_openstates_person_id": None,
                    "full_name": info["name"],
                    "given_name": None,
                    "family_name": None,
                    "primary_party": info["party"],
                    "chamber": info["chamber"],
                    "district_label": info["district_number"],
                    "source_url": None,
                    "retrieved_at": retrieved_at,
                    "external_legiscan_person_id": str(pid),
                }
            )

    if appended_rows:
        person_df = pd.concat([person_df, pd.DataFrame(appended_rows)], ignore_index=True)

    person_df = person_df.reindex(columns=PERSON_CROSSWALK_COLS)
    return person_df, ls_to_internal


# Schemas so an empty result still persists as a real (typed) table.
BILL_COLS = [
    "bill_id",
    "external_legiscan_bill_id",
    "identifier",
    "title",
    "session",
    "source_url",
    "retrieved_at",
]

VOTE_EVENT_COLS = [
    "vote_event_id",
    "external_legiscan_rollcall_id",
    "external_legiscan_bill_id",
    "vote_date",
    "motion_text",
    "result",
    "counts_yes",
    "counts_no",
    "counts_nv",
    "counts_absent",
    "chamber",
    "bill_identifier",
    "bill_title",
    "source_url",
    "source",
    "retrieved_at",
]

VOTE_CAST_COLS = [
    "vote_cast_id",
    "vote_event_id",
    # Carried on the cast itself so the row has a self-contained natural key
    # (roll call, legislator) and can be merged without trusting a surrogate.
    "external_legiscan_rollcall_id",
    "person_id",
    "external_legiscan_person_id",
    "voter_name",
    "position",
    "vote_text_raw",
    "source",
    "retrieved_at",
]

# Natural keys used to merge a partial run into what's already stored. These are
# external LegiScan ids, never surrogates, so a merge survives an id-scheme change.
NATURAL_KEYS = {
    "bill": ["external_legiscan_bill_id"],
    "vote_event": ["external_legiscan_rollcall_id"],
    "vote_cast": ["external_legiscan_rollcall_id", "external_legiscan_person_id"],
}

TABLE_COLS = {
    "bill": BILL_COLS,
    "vote_event": VOTE_EVENT_COLS,
    "vote_cast": VOTE_CAST_COLS,
}


def _chamber_from_id(chamber_id: Any, chamber: Any) -> Optional[str]:
    # LegiScan chamber_id: 1 = House/lower, 2 = Senate/upper. Fall back to text.
    if chamber_id in (1, "1"):
        return "lower"
    if chamber_id in (2, "2"):
        return "upper"
    c = (chamber or "").lower()
    if c.startswith("h"):
        return "lower"
    if c.startswith("s"):
        return "upper"
    return None


def build_vote_tables(
    bills: List[Dict[str, Any]],
    roll_calls_by_id: Dict[int, Dict[str, Any]],
    ls_to_internal: Dict[int, str],
    ls_person_index: Dict[int, Dict[str, Any]],
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    retrieved_at = now_utc_iso()
    bill_rows, vote_event_rows, vote_cast_rows = [], [], []
    seen_bills = set()
    seen_rollcalls = set()

    for bd in bills:
        ext_bill_id = bd.get("bill_id")
        bill_identifier = coalesce(bd.get("bill_number"), bd.get("number"))
        bill_title = coalesce(bd.get("title"), bd.get("description"))
        bill_url = coalesce(bd.get("url"), bd.get("state_link"))
        session_name = (bd.get("session") or {}).get("session_name") if isinstance(bd.get("session"), dict) else None

        if ext_bill_id is not None and ext_bill_id not in seen_bills:
            seen_bills.add(ext_bill_id)
            bill_rows.append(
                {
                    "bill_id": stable_id("bill", "legiscan", ext_bill_id),
                    "external_legiscan_bill_id": str(ext_bill_id),
                    "identifier": bill_identifier,
                    "title": bill_title,
                    "session": session_name,
                    "source_url": bill_url,
                    "retrieved_at": retrieved_at,
                }
            )

        for v in (bd.get("votes") or []):
            rc_id = v.get("roll_call_id")
            if rc_id is None or rc_id in seen_rollcalls:
                continue
            rc = roll_calls_by_id.get(rc_id)
            if not rc:
                continue
            seen_rollcalls.add(rc_id)

            chamber = _chamber_from_id(rc.get("chamber_id"), rc.get("chamber"))
            passed = rc.get("passed")
            result = "pass" if passed in (1, "1", True) else ("fail" if passed in (0, "0", False) else None)

            vote_event_id = stable_id("vote_event", "legiscan", rc_id)
            vote_event_rows.append(
                {
                    "vote_event_id": vote_event_id,
                    "external_legiscan_rollcall_id": str(rc_id),
                    "external_legiscan_bill_id": str(ext_bill_id) if ext_bill_id is not None else None,
                    "vote_date": parse_date_yyyy_mm_dd(rc.get("date")),
                    "motion_text": coalesce(rc.get("desc"), v.get("desc")),
                    "result": result,
                    "counts_yes": rc.get("yea"),
                    "counts_no": rc.get("nay"),
                    "counts_nv": rc.get("nv"),
                    "counts_absent": rc.get("absent"),
                    "chamber": chamber,
                    "bill_identifier": bill_identifier,
                    "bill_title": bill_title,
                    "source_url": coalesce(rc.get("url"), rc.get("state_link"), bill_url),
                    "source": "legiscan",
                    "retrieved_at": retrieved_at,
                }
            )

            for c in (rc.get("votes") or []):
                pid = c.get("people_id")
                position = VOTE_ID_TO_POSITION.get(c.get("vote_id"))
                if position is None:
                    vt = (c.get("vote_text") or "").strip().lower()
                    position = {"yea": "yes", "nay": "no", "nv": "not_voting", "absent": "absent"}.get(vt, vt or None)
                voter_name = coalesce(
                    (ls_person_index.get(pid) or {}).get("name"),
                    c.get("name"),
                )
                vote_cast_rows.append(
                    {
                        # One cast per (roll call, legislator) — re-fetching a corrected
                        # roll call replaces the old row instead of duplicating it.
                        "vote_cast_id": stable_id("vote_cast", "legiscan", rc_id, pid),
                        "vote_event_id": vote_event_id,
                        "external_legiscan_rollcall_id": str(rc_id),
                        "person_id": ls_to_internal.get(pid),
                        "external_legiscan_person_id": str(pid) if pid is not None else None,
                        "voter_name": voter_name,
                        "position": position,
                        "vote_text_raw": c.get("vote_text"),
                        "source": "legiscan",
                        "retrieved_at": retrieved_at,
                    }
                )

    bill_df = pd.DataFrame(bill_rows, columns=BILL_COLS).drop_duplicates(subset=["external_legiscan_bill_id"])
    vote_event_df = pd.DataFrame(vote_event_rows, columns=VOTE_EVENT_COLS)
    vote_cast_df = pd.DataFrame(vote_cast_rows, columns=VOTE_CAST_COLS)
    return bill_df, vote_event_df, vote_cast_df


# =============================
# MERGE (incremental upsert)
# =============================
def read_stored(name: str, columns: List[str]) -> pd.DataFrame:
    """Load the stored curated Parquet for `name`, conformed to the current schema."""
    path = CURATED_DIR / f"{name}.parquet"
    if not path.exists():
        return pd.DataFrame(columns=columns)
    stored = pd.read_parquet(path)
    missing = [c for c in columns if c not in stored.columns]
    extra = [c for c in stored.columns if c not in columns]
    if missing or extra:
        print(f"  note: stored {name}.parquet schema differs "
              f"(missing={missing or '-'}, dropped={extra or '-'})")

    # Without its natural key a stored table can't be matched against this run, and
    # merging would silently collapse every stored row into one null-keyed row.
    key_missing = [c for c in NATURAL_KEYS[name] if c not in stored.columns]
    if key_missing and not stored.empty:
        raise RuntimeError(
            f"Stored {name}.parquet predates the natural-key schema (missing {key_missing}). "
            "Merging it would destroy the stored rows. Migrate it once with:\n"
            "    python src\\migrate_stable_ids.py\n"
            "or discard the stored rows with --rebuild."
        )
    return stored.reindex(columns=columns)


def upsert(name: str, new_df: pd.DataFrame) -> pd.DataFrame:
    """
    Merge this run's rows into the stored table on the table's natural key.

    A run capped by --max-bills covers only part of the session. The old behaviour
    replaced the whole table, so `--max-bills 15` turned a 3,883-bill backfill into
    15 bills. Merging keeps prior coverage and lets a capped run extend it.
    """
    columns = TABLE_COLS[name]
    key = NATURAL_KEYS[name]
    new_df = new_df.reindex(columns=columns)

    stored = read_stored(name, columns)
    if stored.empty:
        return new_df.reset_index(drop=True)

    combined = pd.concat([stored, new_df], ignore_index=True)
    # keep="last" => this run's version of a row wins over the stored one.
    combined = combined.drop_duplicates(subset=key, keep="last").reset_index(drop=True)
    return combined


def normalize_ids(
    bill_df: pd.DataFrame,
    vote_event_df: pd.DataFrame,
    vote_cast_df: pd.DataFrame,
    ls_to_internal: Dict[int, str],
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """
    Re-derive every surrogate key from its natural key, across merged rows.

    This keeps the merge idempotent and migrates rows written by earlier versions of
    this script, which used random uuid4() surrogates. Those ids can never be matched
    on re-ingest, so without this pass a merge would leave the table permanently
    split between old-scheme and new-scheme rows.
    """
    def _to_people_id(v: Any) -> Optional[int]:
        try:
            return int(v)
        except (TypeError, ValueError):
            return None

    bill_df = bill_df.copy()
    bill_df["bill_id"] = [
        stable_id("bill", "legiscan", b) if pd.notna(b) else None
        for b in bill_df["external_legiscan_bill_id"]
    ]

    vote_event_df = vote_event_df.copy()
    vote_event_df["vote_event_id"] = [
        stable_id("vote_event", "legiscan", r) if pd.notna(r) else None
        for r in vote_event_df["external_legiscan_rollcall_id"]
    ]

    vote_cast_df = vote_cast_df.copy()
    rc_ids = vote_cast_df["external_legiscan_rollcall_id"]
    p_ids = vote_cast_df["external_legiscan_person_id"]
    vote_cast_df["vote_cast_id"] = [
        stable_id("vote_cast", "legiscan", r, p) if pd.notna(r) else None
        for r, p in zip(rc_ids, p_ids)
    ]
    vote_cast_df["vote_event_id"] = [
        stable_id("vote_event", "legiscan", r) if pd.notna(r) else None
        for r in rc_ids
    ]
    # Re-point casts at the current person spine where the roster resolves them;
    # keep the stored value otherwise so a partial roster can't blank existing links.
    vote_cast_df["person_id"] = [
        ls_to_internal.get(_to_people_id(p), existing)
        for p, existing in zip(p_ids, vote_cast_df["person_id"])
    ]
    return bill_df, vote_event_df, vote_cast_df


def sort_curated(
    bill_df: pd.DataFrame, vote_event_df: pd.DataFrame, vote_cast_df: pd.DataFrame
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Deterministic row order so re-runs produce reviewable Parquet diffs."""
    bill_df = bill_df.sort_values("external_legiscan_bill_id", kind="stable").reset_index(drop=True)
    vote_event_df = vote_event_df.sort_values(
        ["vote_date", "external_legiscan_rollcall_id"], kind="stable"
    ).reset_index(drop=True)
    vote_cast_df = vote_cast_df.sort_values(
        ["external_legiscan_rollcall_id", "external_legiscan_person_id"], kind="stable"
    ).reset_index(drop=True)
    return bill_df, vote_event_df, vote_cast_df


# =============================
# OUTPUT
# =============================
def load_sqlite_replace(
    person_df: pd.DataFrame,
    bill_df: pd.DataFrame,
    vote_event_df: pd.DataFrame,
    vote_cast_df: pd.DataFrame,
) -> None:
    ve = vote_event_df.copy()
    for col in ("counts_yes", "counts_no", "counts_nv", "counts_absent"):
        ve[col] = pd.to_numeric(ve[col], errors="coerce").astype("Int64")

    con = sqlite3.connect(str(DB_PATH))
    try:
        person_df.to_sql("person", con, if_exists="replace", index=False)
        bill_df.to_sql("bill", con, if_exists="replace", index=False)
        ve.to_sql("vote_event", con, if_exists="replace", index=False)
        vote_cast_df.to_sql("vote_cast", con, if_exists="replace", index=False)

        cur = con.cursor()
        cur.execute("CREATE INDEX IF NOT EXISTS idx_vote_cast_event ON vote_cast(vote_event_id);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_vote_cast_person ON vote_cast(person_id);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_vote_event_bill ON vote_event(external_legiscan_bill_id);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_person_legiscan ON person(external_legiscan_person_id);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_vote_cast_rollcall ON vote_cast(external_legiscan_rollcall_id);")
        con.commit()
    finally:
        con.close()


# =============================
# MAIN
# =============================
def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="LegiScan ingest — canonical MI roll calls.")
    p.add_argument("--session-id", type=int, default=None, help="LegiScan session_id (default: auto-detect current regular MI session).")
    p.add_argument("--max-bills", type=int, default=DEFAULT_MAX_BILLS, help="Cap bills fetched this run (merged into stored coverage; does not truncate it).")
    p.add_argument("--state", type=str, default=STATE, help="Two-letter state (default MI).")
    p.add_argument("--rebuild", action="store_true", help="Discard stored curated rows and rebuild from this run alone (default: merge into what's stored).")
    p.add_argument("--allow-missing-spine", action="store_true", help="Build a LegiScan-only person table when the OpenStates spine cache is absent (default: abort).")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    global STATE
    STATE = args.state.upper()

    ensure_dirs()
    acquire_lock()
    try:
        load_dotenv(PROJECT_ROOT / ".env")
        api_key = os.environ.get("LEGISCAN_API_KEY")
        if not api_key:
            raise RuntimeError(
                f"LEGISCAN_API_KEY not found. Add it to {PROJECT_ROOT / '.env'} "
                "(free key at legiscan.com/legiscan)."
            )
        client = LegiScanClient(api_key=api_key)

        # ---- Session ----
        if args.session_id:
            session_id = args.session_id
            print(f"Using session_id={session_id} (override).")
        else:
            sess = pick_current_session(client)
            session_id = sess["session_id"]
            print(f"Auto-selected session: {sess.get('session_name')} "
                  f"(id={session_id}, {sess.get('year_start')}-{sess.get('year_end')})")
            time.sleep(SLEEP_SECS)

        # ---- People roster (LegiScan) ----
        print("Fetching session people...")
        session_people = fetch_session_people(client, session_id)
        print("LegiScan session people:", len(session_people))
        ls_person_index = build_legiscan_person_index(session_people)
        time.sleep(SLEEP_SECS)

        # ---- Person spine (OpenStates) + crosswalk ----
        openstates_people = load_people_from_cache()
        print("OpenStates people (cache):", len(openstates_people))
        person_df, ls_to_internal = build_person_table_with_crosswalk(
            openstates_people, ls_person_index, allow_missing_spine=args.allow_missing_spine
        )
        matched = int(person_df["external_legiscan_person_id"].notna().sum())
        print(f"Person rows: {len(person_df)} | crosswalked to LegiScan: {matched}")

        # ---- Bills ----
        print("Fetching master list (raw)...")
        master = fetch_master_list_raw(client, session_id)
        print("Bills in session:", len(master))
        time.sleep(SLEEP_SECS)

        change_cache = load_change_hash_cache()
        errors_log = RAW_DIR / "ingest_errors.log"

        bills: List[Dict[str, Any]] = []
        roll_calls_by_id: Dict[int, Dict[str, Any]] = {}
        attempted = 0
        rc_fetched = 0

        for m in master[: args.max_bills]:
            bill_id = m.get("bill_id")
            if bill_id is None:
                continue
            attempted += 1
            try:
                bd = fetch_bill(client, bill_id)
                bills.append(bd)
                change_cache[str(bill_id)] = m.get("change_hash", "")
            except requests.exceptions.HTTPError as e:
                append_line(errors_log, f"HTTPERR\tbill_{bill_id}\t{e}")
                continue
            except Exception as e:
                append_line(errors_log, f"EXC\tbill_{bill_id}\t{e!r}")
                continue
            time.sleep(SLEEP_SECS)

            for v in (bd.get("votes") or []):
                rc_id = v.get("roll_call_id")
                if rc_id is None or rc_id in roll_calls_by_id:
                    continue
                try:
                    rc = fetch_roll_call(client, rc_id)
                    roll_calls_by_id[rc_id] = rc
                    rc_fetched += 1
                except Exception as e:
                    append_line(errors_log, f"EXC\trollcall_{rc_id}\t{e!r}")
                    continue
                time.sleep(SLEEP_SECS)

            if attempted % 10 == 0:
                print(f"  bills: {attempted} | roll calls: {rc_fetched}")

        save_change_hash_cache(change_cache)
        print(f"Fetched {len(bills)} bills, {len(roll_calls_by_id)} roll calls.")

        # ---- Build ----
        bill_df, vote_event_df, vote_cast_df = build_vote_tables(
            bills, roll_calls_by_id, ls_to_internal, ls_person_index
        )
        fetched = (len(bill_df), len(vote_event_df), len(vote_cast_df))

        # ---- Merge into stored coverage ----
        if args.rebuild:
            print("\n--rebuild: discarding stored curated rows.")
        else:
            print("\nMerging into stored curated tables...")
            bill_df = upsert("bill", bill_df)
            vote_event_df = upsert("vote_event", vote_event_df)
            vote_cast_df = upsert("vote_cast", vote_cast_df)

        bill_df, vote_event_df, vote_cast_df = normalize_ids(
            bill_df, vote_event_df, vote_cast_df, ls_to_internal
        )
        bill_df, vote_event_df, vote_cast_df = sort_curated(bill_df, vote_event_df, vote_cast_df)

        # ---- QA ----
        unknown = int(vote_cast_df["person_id"].isna().sum()) if len(vote_cast_df) else 0
        orphans = 0
        if len(vote_cast_df):
            orphans = int((~vote_cast_df["vote_event_id"].isin(vote_event_df["vote_event_id"])).sum())

        print("\nQA (this run -> stored total):")
        print(f"person rows:     {len(person_df)}")
        print(f"bill rows:       {fetched[0]} -> {len(bill_df)}")
        print(f"vote_event rows: {fetched[1]} -> {len(vote_event_df)}")
        print(f"vote_cast rows:  {fetched[2]} -> {len(vote_cast_df)}")
        print("vote_cast with unknown person_id:", unknown)
        print("vote_cast orphaned from vote_event:", orphans)
        if len(vote_event_df):
            print("vote_event by chamber:")
            print(vote_event_df["chamber"].value_counts(dropna=False).to_string())

        write_parquet(person_df, "person")
        write_parquet(bill_df, "bill")
        write_parquet(vote_event_df, "vote_event")
        write_parquet(vote_cast_df, "vote_cast")
        print("\nWrote Parquet to", CURATED_DIR)

        load_sqlite_replace(person_df, bill_df, vote_event_df, vote_cast_df)
        print("Loaded SQLite:", DB_PATH)
    finally:
        release_lock()


if __name__ == "__main__":
    main()
