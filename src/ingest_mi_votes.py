r"""
OpenStates v3 ingest — person spine + bill catalog raw cache.

This script owns exactly two things:

  1. the **person spine** (`build_person_table`), which ingest_legiscan.py crosswalks
     LegiScan legislators onto by (chamber, district); and
  2. the **raw JSON cache** under data/raw/openstates_v3/ (people, bills, bill detail).

It deliberately does **not** write the curated vote tables. OpenStates has sparse MI
*House* roll-call coverage, so LegiScan is the canonical roll-call source — see
ingest_legiscan.py. This script used to rebuild person/bill/vote_event/vote_cast with
an OpenStates-shaped schema, which meant running it silently overwrote the LegiScan
backfill with sparser, differently-shaped data. That write path is gone.

The OpenStates vote payloads are still saved to raw JSON (include=votes), so a future
cross-validation pass against LegiScan can be rebuilt from disk without re-fetching.

    python src\ingest_mi_votes.py --max-bills 40
    python src\ingest_mi_votes.py --refresh-people    # refresh the spine cache

Requires OPENSTATES_API_KEY in .env.
"""
from __future__ import annotations

import argparse
import json
import os
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
import requests
from dotenv import load_dotenv


# =============================
# CONFIG
# =============================
# Derive the project root from this file's location (src/ -> project root),
# so the script keeps working regardless of where the project lives.
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Loaded at import (not just in main) so TRACE_DB_PATH set in .env is visible to
# resolve_db_path() below, and to every module that imports DB_PATH from here.
load_dotenv(PROJECT_ROOT / ".env")

RAW_DIR = PROJECT_ROOT / "data" / "raw" / "openstates_v3"
CURATED_DIR = PROJECT_ROOT / "data" / "curated"


def resolve_db_path() -> Path:
    """
    Where the SQLite query layer lives.

    The DB is a *derived* artifact — `data/curated/*.parquet` is the tracked source of
    truth and rebuilds it (see src/build_db.py). It is deliberately kept OUT of the
    repo: the federal backfill pushed it past 100 MiB, which is GitHub's hard
    per-file limit, and committing a regenerable binary that large would bloat history
    permanently.

    Resolution order:
      1. TRACE_DB_PATH        — explicit override (set it in .env)
      2. %OneDrive%/trace/    — syncs the DB between machines without going near git
      3. data/db/             — local fallback (git-ignored) when OneDrive is absent
    """
    override = os.environ.get("TRACE_DB_PATH")
    if override:
        return Path(override).expanduser()

    onedrive = os.environ.get("OneDrive") or os.environ.get("OneDriveConsumer")
    if onedrive:
        root = Path(onedrive).expanduser()
        if root.exists():
            return root / "trace" / "tracethevote.sqlite"

    return PROJECT_ROOT / "data" / "db" / "tracethevote.sqlite"


DB_PATH = resolve_db_path()

OPENSTATES_V3_BASE = "https://v3.openstates.org"
JURISDICTION_NAME = "Michigan"

# MVP limits (increase later)
PEOPLE_PER_PAGE = 50
MAX_BILLS = 40
BILLS_PER_PAGE = 20

# OpenStates: you observed a 10/min limit => stay under it
SLEEP_SECS = 6.5
MAX_RETRIES = 5

# IMPORTANT: include votes in bill detail
BILL_DETAIL_INCLUDE = "votes"  # later: "votes,sponsorships,actions"

# People refresh cadence (avoid daily re-download)
PEOPLE_REFRESH_DAYS = 7

# Lock file (prevent overlapping unattended runs)
LOCK_PATH = PROJECT_ROOT / "data" / "run.lock"


# =============================
# HELPERS
# =============================
def now_utc_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


# Fixed namespace for UUIDv5 surrogate keys. NEVER change this value: it would
# renumber every id in the curated tables and break incremental merges.
STABLE_ID_NAMESPACE = uuid.UUID("9f8b7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d")


def stable_id(kind: str, *parts: Any) -> str:
    """
    Deterministic surrogate key derived from a row's natural key.

    Reruns must yield the SAME id for the same real-world row. Random uuid4()
    surrogates renumbered every table on every run, which (a) made incremental
    merges impossible — nothing could be matched against what was already stored —
    and (b) would break Phase 4's per-legislator page URLs on each rebuild.
    """
    key = ":".join([kind, *(str(p) for p in parts)])
    return str(uuid.uuid5(STABLE_ID_NAMESPACE, key))


def safe_filename(s: str) -> str:
    return "".join(c if c.isalnum() or c in ("-", "_", ".") else "_" for c in s)[:180]


def ensure_dirs() -> None:
    (RAW_DIR / "people").mkdir(parents=True, exist_ok=True)
    (RAW_DIR / "bills").mkdir(parents=True, exist_ok=True)
    (RAW_DIR / "bill_detail").mkdir(parents=True, exist_ok=True)
    CURATED_DIR.mkdir(parents=True, exist_ok=True)
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)


def coalesce(*vals):
    for v in vals:
        if v is None:
            continue
        if isinstance(v, str) and v.strip() == "":
            continue
        return v
    return None


def parse_date_yyyy_mm_dd(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    return value[:10]


def append_line(path: Path, line: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(line.rstrip() + "\n")


def save_raw_json(kind: str, label: str, obj: Dict[str, Any]) -> Path:
    day = datetime.now().strftime("%Y-%m-%d")
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = RAW_DIR / kind / day
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{ts}__{safe_filename(label)}.json"
    path.write_text(json.dumps(obj, indent=2), encoding="utf-8")
    return path


def normalize_bill_uuid(ocd_bill_id: str) -> str:
    """
    /bills results often return "ocd-bill/<uuid>".
    We normalize to "<uuid>".
    """
    s = (ocd_bill_id or "").strip()
    if s.startswith("ocd-bill/"):
        return s.split("/", 1)[1]
    return s


def bill_detail_cached(bill_uuid: str) -> Optional[dict]:
    """
    Resume-safe cache: any saved JSON whose filename includes bill_<uuid>.json
    """
    base = RAW_DIR / "bill_detail"
    if not base.exists():
        return None
    matches = list(base.rglob(f"*bill_{bill_uuid}.json"))
    if not matches:
        return None
    newest = max(matches, key=lambda p: p.stat().st_mtime)
    return json.loads(newest.read_text(encoding="utf-8"))


def acquire_lock() -> None:
    """
    Prevent overlapping runs (scheduler + manual).
    If lock exists and is recent, abort.
    """
    if LOCK_PATH.exists():
        age_sec = time.time() - LOCK_PATH.stat().st_mtime
        # If a prior run died, you can delete run.lock manually
        raise RuntimeError(f"Lock file exists: {LOCK_PATH} (age ~{int(age_sec)}s). Aborting to prevent overlap.")
    LOCK_PATH.write_text(now_utc_iso(), encoding="utf-8")


def release_lock() -> None:
    try:
        if LOCK_PATH.exists():
            LOCK_PATH.unlink()
    except Exception:
        # don't crash cleanup
        pass


# =============================
# API CLIENT (REST)
# =============================
@dataclass
class OpenStatesV3Client:
    api_key: str

    def get(self, path: str, params: Dict[str, Any]) -> Dict[str, Any]:
        url = f"{OPENSTATES_V3_BASE}{path}"
        headers = {"X-API-KEY": self.api_key}

        last_status = None
        last_text = None

        for attempt in range(1, MAX_RETRIES + 1):
            resp = requests.get(url, headers=headers, params=params, timeout=60)
            last_status = resp.status_code
            last_text = (resp.text or "")[:500]

            # Rate limited (429)
            if resp.status_code == 429:
                ra = resp.headers.get("Retry-After")
                if ra:
                    try:
                        wait = int(float(ra)) + 1
                    except ValueError:
                        wait = 65
                else:
                    wait = 65
                time.sleep(wait)
                continue

            # Transient
            if resp.status_code in (500, 502, 503, 504):
                wait = min(30, (2 ** attempt) * 0.75)
                time.sleep(wait)
                continue

            # Let caller handle 404 meaningfully
            if resp.status_code == 404:
                resp.raise_for_status()

            resp.raise_for_status()
            return resp.json()

        raise RuntimeError(
            f"Failed after {MAX_RETRIES} retries: GET {url} "
            f"(last_status={last_status}, last_body_snip={last_text!r})"
        )


# =============================
# FETCHERS
# =============================
def _extract_results(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    if isinstance(payload.get("results"), list):
        return payload["results"]
    if isinstance(payload.get("data"), list):
        return payload["data"]
    if isinstance(payload, list):
        return payload
    return []


def _find_latest_people_day_dir() -> Optional[Path]:
    base = RAW_DIR / "people"
    if not base.exists():
        return None
    day_dirs = [p for p in base.iterdir() if p.is_dir()]
    if not day_dirs:
        return None
    return max(day_dirs, key=lambda p: p.stat().st_mtime)


def _people_cache_is_fresh(max_age_days: int) -> bool:
    day_dir = _find_latest_people_day_dir()
    if not day_dir:
        return False
    age_sec = time.time() - day_dir.stat().st_mtime
    return age_sec <= (max_age_days * 86400)


def load_people_from_cache() -> List[Dict[str, Any]]:
    """
    Load most recent cached people pages from RAW_DIR/people/<YYYY-MM-DD>/*.json
    """
    day_dir = _find_latest_people_day_dir()
    if not day_dir:
        return []
    files = sorted(day_dir.glob("*.json"), key=lambda p: p.stat().st_mtime)
    all_people: List[Dict[str, Any]] = []
    for f in files:
        payload = json.loads(f.read_text(encoding="utf-8"))
        batch = _extract_results(payload)
        all_people.extend(batch)
    # de-dupe by id
    seen = set()
    deduped = []
    for p in all_people:
        pid = coalesce(p.get("id"), p.get("_id"))
        if pid and pid in seen:
            continue
        if pid:
            seen.add(pid)
        deduped.append(p)
    return deduped


def fetch_people_mi(client: OpenStatesV3Client, per_page: int = 50, max_pages: int = 400) -> List[Dict[str, Any]]:
    all_people: List[Dict[str, Any]] = []
    page = 1
    while page <= max_pages:
        payload = client.get(
            "/people",
            params={
                "jurisdiction": JURISDICTION_NAME,
                "page": page,
                "per_page": per_page,
            },
        )
        save_raw_json("people", f"people_page_{page}", payload)
        batch = _extract_results(payload)

        all_people.extend(batch)
        if len(batch) < per_page:
            break

        page += 1
        time.sleep(SLEEP_SECS)

    return all_people


def fetch_bills_mi(
    client: OpenStatesV3Client,
    per_page: int = 20,
    max_bills: int = 200,
    max_pages: int = 500,
    session: Optional[str] = None,
) -> List[Dict[str, Any]]:
    all_bills: List[Dict[str, Any]] = []
    page = 1
    while page <= max_pages and len(all_bills) < max_bills:
        params: Dict[str, Any] = {
            "jurisdiction": JURISDICTION_NAME,
            "page": page,
            "per_page": per_page,
        }
        if session:
            params["session"] = session

        payload = client.get("/bills", params=params)
        save_raw_json("bills", f"bills_page_{page}", payload)

        batch = _extract_results(payload)
        all_bills.extend(batch)

        if len(batch) < per_page:
            break

        page += 1
        time.sleep(SLEEP_SECS)

    return all_bills[:max_bills]


def fetch_bill_detail_by_uuid(client: OpenStatesV3Client, bill_uuid: str) -> Dict[str, Any]:
    """
    GET /bills/ocd-bill/{uuid}
    Use include=votes to ensure votes are returned when available.
    """
    path = f"/bills/ocd-bill/{bill_uuid}"
    payload = client.get(path, params={"include": BILL_DETAIL_INCLUDE})
    save_raw_json("bill_detail", f"bill_{bill_uuid}", payload)
    return payload


# =============================
# TRANSFORMS
# =============================
# Declared so an empty spine still yields a real (typed, correctly ordered) table
# rather than a 0x0 DataFrame that silently reshapes everything downstream.
PERSON_COLS = [
    "person_id",
    "external_openstates_person_id",
    "full_name",
    "given_name",
    "family_name",
    "primary_party",
    "chamber",
    "district_label",
    "source_url",
    "retrieved_at",
]


def build_person_table(people: List[Dict[str, Any]]) -> pd.DataFrame:
    retrieved_at = now_utc_iso()
    rows = []

    for p in people:
        ext_id = coalesce(p.get("id"), p.get("_id"))
        full_name = coalesce(p.get("name"), p.get("full_name"))
        given_name = coalesce(p.get("given_name"), p.get("givenName"))
        family_name = coalesce(p.get("family_name"), p.get("familyName"))
        party = coalesce(p.get("party"), p.get("primary_party"), p.get("primaryParty"))

        current_role = p.get("current_role") or {}
        chamber = coalesce(current_role.get("org_classification"), current_role.get("organization_classification"))
        district = coalesce(current_role.get("district"), current_role.get("post"), current_role.get("district_label"))

        source_url = None
        sources = p.get("sources") or []
        if isinstance(sources, list) and sources:
            if isinstance(sources[0], str):
                source_url = sources[0]
            elif isinstance(sources[0], dict):
                source_url = sources[0].get("url")

        rows.append(
            {
                # Keyed on the OpenStates id where present; fall back to the name so
                # id-less rows don't all collide on a single "None" key.
                "person_id": stable_id("person", "openstates", coalesce(ext_id, full_name)),
                "external_openstates_person_id": ext_id,
                "full_name": full_name,
                "given_name": given_name,
                "family_name": family_name,
                "primary_party": party,
                "chamber": chamber,
                "district_label": district,
                "source_url": source_url,
                "retrieved_at": retrieved_at,
            }
        )

    df = pd.DataFrame(rows, columns=PERSON_COLS)
    return df.drop_duplicates(subset=["external_openstates_person_id"]).reset_index(drop=True)


# =============================
# OUTPUT
# =============================
def write_parquet(df: pd.DataFrame, name: str) -> Path:
    path = CURATED_DIR / f"{name}.parquet"
    df.to_parquet(path, index=False)
    return path


# =============================
# MAIN
# =============================
def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--refresh-people", action="store_true", help="Force refresh people from API (ignore cache).")
    p.add_argument("--max-bills", type=int, default=MAX_BILLS, help="Override MAX_BILLS for this run.")
    return p.parse_args()


def main() -> None:
    args = parse_args()

    ensure_dirs()
    acquire_lock()
    try:
        load_dotenv(PROJECT_ROOT / ".env")

        api_key = os.environ.get("OPENSTATES_API_KEY")
        if not api_key:
            raise RuntimeError(f"OPENSTATES_API_KEY not found. Confirm {PROJECT_ROOT / '.env'} exists and is loaded.")

        client = OpenStatesV3Client(api_key=api_key)

        # ---- People (cached) ----
        if (not args.refresh_people) and _people_cache_is_fresh(PEOPLE_REFRESH_DAYS):
            print(f"People cache is fresh (<= {PEOPLE_REFRESH_DAYS} days). Loading from cache...")
            people = load_people_from_cache()
        else:
            print("Fetching MI people...")
            people = fetch_people_mi(client, per_page=PEOPLE_PER_PAGE)

        print("People fetched:", len(people))

        person_df = build_person_table(people)

        # ---- Bills ----
        max_bills = int(args.max_bills)
        print("Fetching MI bills (seed set for votes)...")
        bills = fetch_bills_mi(client, per_page=BILLS_PER_PAGE, max_bills=max_bills)
        print("Bills fetched:", len(bills))

        errors_log = RAW_DIR / "bill_detail_errors.log"

        bill_details: List[Dict[str, Any]] = []
        skipped_404 = 0
        skipped_other = 0
        used_cache = 0

        for i, b in enumerate(bills, start=1):
            ocd_bill_id = coalesce(b.get("id"), b.get("_id"))
            if not ocd_bill_id:
                continue

            bill_uuid = normalize_bill_uuid(ocd_bill_id)

            # Resume-safe: use cached JSON if present
            cached = bill_detail_cached(bill_uuid)
            if cached is not None:
                bill_details.append(cached)
                used_cache += 1
                continue

            try:
                bd = fetch_bill_detail_by_uuid(client, bill_uuid)
                bill_details.append(bd)

            except requests.exceptions.HTTPError as e:
                status = getattr(e.response, "status_code", None)
                if status == 404:
                    skipped_404 += 1
                    append_line(errors_log, f"404\t{ocd_bill_id}")
                    continue
                skipped_other += 1
                append_line(errors_log, f"HTTPERR({status})\t{ocd_bill_id}\t{str(e)}")
                continue

            except Exception as e:
                skipped_other += 1
                append_line(errors_log, f"EXC\t{ocd_bill_id}\t{repr(e)}")
                continue

            if i % 10 == 0:
                print(
                    f"  bill details attempted: {i} | ok: {len(bill_details)} | "
                    f"cache: {used_cache} | 404: {skipped_404} | other: {skipped_other}"
                )

            time.sleep(SLEEP_SECS)

        print(f"Bill detail fetch done. ok={len(bill_details)} cache={used_cache} 404={skipped_404} other={skipped_other}")
        print(f"See log: {errors_log}")

        # ---- Report only ----
        # This script does NOT write the curated tables. It refreshes the raw cache and
        # the person spine; ingest_legiscan.py reads that spine and owns person / bill /
        # vote_event / vote_cast. Writing them here would clobber the LegiScan backfill
        # with a sparser, OpenStates-shaped schema.
        os_votes = sum(len(bd.get("votes") or []) for bd in bill_details)

        print("\nQA (raw cache refreshed — no curated tables written):")
        print("person spine rows available:", len(person_df))
        print("bill detail payloads cached:", len(bill_details))
        print("OpenStates vote payloads seen (not ingested):", os_votes)
        print(f"\nRaw JSON: {RAW_DIR}")
        print("Build the curated tables with:  python src\\ingest_legiscan.py")

    finally:
        release_lock()


if __name__ == "__main__":
    main()
