from __future__ import annotations

import argparse
import json
import os
import sqlite3
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import requests
from dotenv import load_dotenv


# =============================
# CONFIG
# =============================
# Derive the project root from this file's location (src/ -> project root),
# so the script keeps working regardless of where the project lives.
PROJECT_ROOT = Path(__file__).resolve().parent.parent

RAW_DIR = PROJECT_ROOT / "data" / "raw" / "openstates_v3"
CURATED_DIR = PROJECT_ROOT / "data" / "curated"
DB_PATH = PROJECT_ROOT / "data" / "db" / "tracethevote.sqlite"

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


def new_uuid() -> str:
    return str(uuid.uuid4())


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
                "person_id": new_uuid(),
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

    df = pd.DataFrame(rows).drop_duplicates(subset=["external_openstates_person_id"])
    return df


# Define schemas so "empty" is still a real table (a column-less DataFrame can't be persisted)
VOTE_EVENT_COLS = [
    "vote_event_id",
    "external_openstates_vote_id",
    "vote_date",
    "motion_text",
    "result",
    "counts_yes",
    "counts_no",
    "organization_name",
    "organization_classification",
    "external_openstates_bill_id",
    "bill_identifier",
    "bill_title",
    "source_url",
    "retrieved_at",
]

VOTE_CAST_COLS = [
    "vote_cast_id",
    "vote_event_id",
    "person_id",
    "external_openstates_person_id",
    "voter_name",
    "position",
    "source_url",
    "retrieved_at",
]

BILL_COLS = [
    "bill_id",
    "external_openstates_bill_id",
    "identifier",
    "title",
    "retrieved_at",
]


def build_vote_tables_from_bill_details(
    bill_details: List[Dict[str, Any]],
    person_map: Dict[str, str],
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    retrieved_at = now_utc_iso()
    vote_event_rows = []
    vote_cast_rows = []
    bill_rows = []

    seen_bill_ids = set()

    for bd in bill_details:
        ext_bill_id = coalesce(bd.get("id"), bd.get("_id"))
        bill_identifier = coalesce(bd.get("identifier"))
        bill_title = coalesce(bd.get("title"))

        if ext_bill_id and ext_bill_id not in seen_bill_ids:
            seen_bill_ids.add(ext_bill_id)
            bill_rows.append(
                {
                    "bill_id": new_uuid(),
                    "external_openstates_bill_id": ext_bill_id,
                    "identifier": bill_identifier,
                    "title": bill_title,
                    "retrieved_at": retrieved_at,
                }
            )

        votes = bd.get("votes") or []
        if not isinstance(votes, list):
            votes = []

        for v in votes:
            ext_vote_id = coalesce(v.get("id"), v.get("_id"))
            vote_date = parse_date_yyyy_mm_dd(coalesce(v.get("start_date"), v.get("date")))
            motion_text = coalesce(v.get("motion_text"), v.get("motion"))
            result = coalesce(v.get("result"), v.get("outcome"))

            org = v.get("organization") or {}
            organization_name = coalesce(org.get("name"), v.get("organization_name"))
            organization_classification = coalesce(org.get("classification"), v.get("organization_classification"), v.get("chamber"))

            counts_yes = None
            counts_no = None
            counts = v.get("counts") or []
            if isinstance(counts, list):
                for c in counts:
                    opt = (c.get("option") or "").lower()
                    val = c.get("value")
                    if opt in ("yes", "yea", "y"):
                        counts_yes = val
                    if opt in ("no", "nay", "n"):
                        counts_no = val

            source_url = None
            sources = v.get("sources") or bd.get("sources") or []
            if isinstance(sources, list) and sources:
                if isinstance(sources[0], str):
                    source_url = sources[0]
                elif isinstance(sources[0], dict):
                    source_url = sources[0].get("url")

            vote_event_id = new_uuid()
            vote_event_rows.append(
                {
                    "vote_event_id": vote_event_id,
                    "external_openstates_vote_id": ext_vote_id,
                    "vote_date": vote_date,
                    "motion_text": motion_text,
                    "result": result,
                    "counts_yes": counts_yes,
                    "counts_no": counts_no,
                    "organization_name": organization_name,
                    "organization_classification": organization_classification,
                    "external_openstates_bill_id": ext_bill_id,
                    "bill_identifier": bill_identifier,
                    "bill_title": bill_title,
                    "source_url": source_url,
                    "retrieved_at": retrieved_at,
                }
            )

            casts = v.get("votes") or v.get("roll_call") or []
            if not isinstance(casts, list):
                casts = []

            for c in casts:
                option = coalesce(c.get("option"), c.get("vote"), c.get("position"))
                voter = c.get("voter") or {}

                ext_person_id = coalesce(voter.get("id"), c.get("voter_id"), c.get("person_id"))
                voter_name = coalesce(voter.get("name"), c.get("voter_name"), c.get("name"))

                person_id = person_map.get(ext_person_id)

                vote_cast_rows.append(
                    {
                        "vote_cast_id": new_uuid(),
                        "vote_event_id": vote_event_id,
                        "person_id": person_id,
                        "external_openstates_person_id": ext_person_id,
                        "voter_name": voter_name,
                        "position": option,
                        "source_url": source_url,
                        "retrieved_at": retrieved_at,
                    }
                )

    vote_event_df = pd.DataFrame(vote_event_rows, columns=VOTE_EVENT_COLS)
    vote_cast_df = pd.DataFrame(vote_cast_rows, columns=VOTE_CAST_COLS)
    bill_df = pd.DataFrame(bill_rows, columns=BILL_COLS).drop_duplicates(subset=["external_openstates_bill_id"])

    return vote_event_df, vote_cast_df, bill_df


# =============================
# OUTPUT
# =============================
def write_parquet(df: pd.DataFrame, name: str) -> Path:
    path = CURATED_DIR / f"{name}.parquet"
    df.to_parquet(path, index=False)
    return path


def load_sqlite_replace(person_df: pd.DataFrame, bill_df: pd.DataFrame, vote_event_df: pd.DataFrame, vote_cast_df: pd.DataFrame) -> None:
    """
    Replace the persisted SQLite tables. SQLite has no schemas, so tables live in
    the default namespace: person, bill, vote_event, vote_cast.

    Type notes (SQLite is dynamically typed / has no native DATE):
      - vote_date is stored as ISO 'YYYY-MM-DD' TEXT (sorts/compares correctly).
      - counts_yes / counts_no are coerced to nullable integers.
    """
    ve = vote_event_df.copy()
    for col in ("counts_yes", "counts_no"):
        ve[col] = pd.to_numeric(ve[col], errors="coerce").astype("Int64")

    con = sqlite3.connect(str(DB_PATH))
    try:
        person_df.to_sql("person", con, if_exists="replace", index=False)
        bill_df.to_sql("bill", con, if_exists="replace", index=False)
        ve.to_sql("vote_event", con, if_exists="replace", index=False)
        vote_cast_df.to_sql("vote_cast", con, if_exists="replace", index=False)

        # Indexes on the join keys for snappier interactive queries.
        cur = con.cursor()
        cur.execute("CREATE INDEX IF NOT EXISTS idx_vote_cast_event ON vote_cast(vote_event_id);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_vote_cast_person ON vote_cast(person_id);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_vote_event_bill ON vote_event(external_openstates_bill_id);")
        con.commit()
    finally:
        con.close()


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
        person_map = dict(zip(person_df["external_openstates_person_id"], person_df["person_id"]))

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

        vote_event_df, vote_cast_df, bill_df = build_vote_tables_from_bill_details(bill_details, person_map)

        print("Vote events extracted:", len(vote_event_df))
        print("Vote casts extracted:", len(vote_cast_df))

        unknown = int(vote_cast_df["person_id"].isna().sum()) if len(vote_cast_df) else 0
        print("\nQA:")
        print("person rows:", len(person_df))
        print("bill rows:", len(bill_df))
        print("vote_event rows:", len(vote_event_df))
        print("vote_cast rows:", len(vote_cast_df))
        print("vote_cast with unknown person_id:", unknown)

        p_person = write_parquet(person_df, "person")
        p_bill = write_parquet(bill_df, "bill")
        p_event = write_parquet(vote_event_df, "vote_event")
        p_cast = write_parquet(vote_cast_df, "vote_cast")

        print("\nWrote Parquet:")
        print(" -", p_person)
        print(" -", p_bill)
        print(" -", p_event)
        print(" -", p_cast)

        load_sqlite_replace(person_df, bill_df, vote_event_df, vote_cast_df)
        print("\nLoaded SQLite:", DB_PATH)

        print("\nSample query (SQLite):")
        print("  SELECT full_name, primary_party, chamber, district_label FROM person ORDER BY full_name LIMIT 10;")
        print("  SELECT vote_date, organization_name, bill_identifier, result FROM vote_event ORDER BY vote_date DESC LIMIT 10;")

    finally:
        release_lock()


if __name__ == "__main__":
    main()
