r"""
Federal ingest — Michigan's US House + US Senate delegation (Phase 2).

Covers the last N Congresses (default 10 => 20 years) of roll-call votes and the
bills those votes were taken on, for Michigan's federal delegation only.

Sources, all **keyless** (deliberate: the state pipeline already needs two API keys,
and a fresh clone with no .env must still be able to build the federal tables):

  - `unitedstates/congress-legislators` (public domain) — the person spine. Its `id`
    block is the crosswalk hub that makes this whole project joinable end to end:
        bioguide -> House Clerk / Senate.gov / Congress.gov
        icpsr    -> Voteview roll calls          (Phase 2, this file)
        fec      -> FEC candidate + committees   (Phase 3, campaign finance)
        opensecrets -> CRP industry tags         (Phase 3, license permitting)
  - `Voteview` (voteview.com, Lewis et al.) — roll calls and member-level cast votes
    for every Congress. Pulled per-Congress (~7 MB) rather than as the full-history
    HSall_votes.csv (~700 MB).

Table ownership (see CLAUDE.md): this script owns `fed_person`, `fed_term`,
`fed_bill`, `fed_vote_event`, `fed_vote_cast` and NOTHING else. Federal rows live in
their own `fed_*` namespace rather than being mixed into the state `person` / `bill` /
`vote_event` / `vote_cast` tables, because ingest_legiscan.load_sqlite_replace() writes
those four with `if_exists="replace"` — a federal row placed there would be silently
destroyed by the next state ingest. Cross-jurisdiction reads go through the union
views this script creates (`person_all`, `vote_event_all`, `vote_cast_all`).

    python src\ingest_federal.py                      # last 10 Congresses (110-119)
    python src\ingest_federal.py --start-congress 116 # narrower backfill
    python src\ingest_federal.py --refresh            # re-download cached sources
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import time
import xml.etree.ElementTree as ET
import zipfile
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import pandas as pd
import requests

# Reuse the pure helpers from the state ingest (import-safe: its logic is gated behind
# `if __name__ == "__main__"`). Running this file as a script puts src/ on sys.path[0],
# so a bare module import resolves — same convention as ingest_legiscan.py.
from ingest_mi_votes import (  # noqa: E402
    coalesce,
    now_utc_iso,
    stable_id,
    append_line,
    write_parquet,
    PROJECT_ROOT,
    CURATED_DIR,
    DB_PATH,
)


# =============================
# CONFIG
# =============================
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "federal"
LOCK_PATH = PROJECT_ROOT / "data" / "run.lock"

CONGRESS_LEGISLATORS_BASE = "https://unitedstates.github.io/congress-legislators"
VOTEVIEW_BASE = "https://voteview.com/static/data/out"

STATE = "MI"
JURISDICTION = "us-federal"

DEFAULT_N_CONGRESSES = 10

SLEEP_SECS = 0.4
MAX_RETRIES = 5

# Voteview cast_code semantics (voteview.com/articles/data_help_votes).
# 0 means "not a member of this chamber for this vote" and is NOT an abstention —
# it must never be stored as a cast, or every member would appear to have abstained
# on every vote taken before they were sworn in.
CAST_CODE_TO_POSITION = {
    1: "yes",       # Yea
    2: "yes",       # Paired Yea
    3: "yes",       # Announced Yea
    4: "no",        # Announced Nay
    5: "no",        # Paired Nay
    6: "no",        # Nay
    7: "present",
    8: "present",
    9: "not_voting",
}
NOT_A_MEMBER_CAST_CODE = 0

# The state tables use lower/upper for chamber; federal reuses that vocabulary so the
# union views are queryable across jurisdictions without a CASE per source.
VOTEVIEW_CHAMBER_TO_CHAMBER = {"House": "lower", "Senate": "upper"}

# congress-legislators term types.
TERM_TYPE_TO_CHAMBER = {"rep": "lower", "sen": "upper"}


# =============================
# CONGRESS <-> YEAR ARITHMETIC
# =============================
def congress_start_year(congress: int) -> int:
    """First year of a Congress. The 119th convened in 2025."""
    return 1787 + 2 * congress


def congress_end_year(congress: int) -> int:
    """Second (final) year of a Congress. The 119th runs through 2026."""
    return congress_start_year(congress) + 1


def congress_for_year(year: int) -> int:
    """Congress sitting during `year`. Both 2025 and 2026 map to the 119th."""
    return (year - 1787) // 2


def fec_cycle_for_congress(congress: int) -> int:
    """
    FEC two-year election cycle that seated this Congress.

    The 119th (2025-2026) was elected in Nov 2024, so its money lives in the 2024
    cycle. Phase 3 joins on this: contributions are filed per cycle, votes happen
    per Congress, and this is the bridge between them.
    """
    return congress_start_year(congress) - 1


# =============================
# HELPERS
# =============================
def ensure_dirs() -> None:
    for kind in ("congress_legislators", "voteview"):
        (RAW_DIR / kind).mkdir(parents=True, exist_ok=True)
    CURATED_DIR.mkdir(parents=True, exist_ok=True)
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)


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


def _to_int(value: Any) -> Optional[int]:
    try:
        if value is None or (isinstance(value, float) and pd.isna(value)):
            return None
        return int(value)
    except (TypeError, ValueError):
        return None


def _clean_str(value: Any) -> Optional[str]:
    """Normalize pandas NaN / empty string to None so Parquet nulls stay real nulls."""
    if value is None:
        return None
    if isinstance(value, float) and pd.isna(value):
        return None
    s = str(value).strip()
    return s or None


# =============================
# DOWNLOAD (cached)
# =============================
@dataclass
class Downloader:
    """Caching HTTP fetcher. Re-runs read from data/raw/ unless --refresh is passed."""

    refresh: bool = False

    def fetch(self, url: str, dest: Path, label: str, stream: bool = False) -> Optional[Path]:
        """
        Download `url` to `dest` unless already cached. Returns None on 404.

        `stream=True` writes in chunks — the govinfo BILLSTATUS zips run to ~30 MB
        each and shouldn't be held in memory whole.
        """
        if dest.exists() and not self.refresh:
            return dest

        last_status = None
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                resp = requests.get(url, timeout=180, stream=stream)
            except requests.RequestException:
                time.sleep(min(30, (2**attempt) * 0.75))
                continue

            last_status = resp.status_code
            if resp.status_code == 404:
                # A Congress with no published file yet (e.g. the current one, mid-term
                # for some products). Skip it rather than aborting the whole backfill.
                return None
            if resp.status_code == 429 or resp.status_code in (500, 502, 503, 504):
                time.sleep(min(30, (2**attempt) * 0.75))
                continue

            resp.raise_for_status()
            dest.parent.mkdir(parents=True, exist_ok=True)
            # Write to a temp path first so an interrupted download can't leave a
            # truncated file that later runs would treat as a valid cache hit.
            tmp = dest.with_suffix(dest.suffix + ".part")
            if stream:
                with tmp.open("wb") as fh:
                    for chunk in resp.iter_content(chunk_size=1 << 20):
                        fh.write(chunk)
            else:
                tmp.write_bytes(resp.content)
            tmp.replace(dest)
            return dest

        raise RuntimeError(f"Failed after {MAX_RETRIES} retries: {label} ({url}, last_status={last_status})")


def fetch_congress_legislators(dl: Downloader) -> List[Dict[str, Any]]:
    """Current + historical legislators, concatenated. Historical is ~10 MB."""
    people: List[Dict[str, Any]] = []
    for name in ("legislators-current", "legislators-historical"):
        dest = RAW_DIR / "congress_legislators" / f"{name}.json"
        path = dl.fetch(f"{CONGRESS_LEGISLATORS_BASE}/{name}.json", dest, name)
        if path is None:
            continue
        people.extend(json.loads(path.read_text(encoding="utf-8")))
    return people


def fetch_voteview(dl: Downloader, kind: str, congress: int, chamber_letter: str) -> Optional[pd.DataFrame]:
    """
    Pull one Voteview per-Congress CSV. `kind` is votes | rollcalls | members.

    Per-Congress files keep a 10-Congress backfill at ~100 MB total; the equivalent
    full-history HSall_votes.csv is ~700 MB.
    """
    fname = f"{chamber_letter}{congress}_{kind}.csv"
    dest = RAW_DIR / "voteview" / fname
    path = dl.fetch(f"{VOTEVIEW_BASE}/{kind}/{fname}", dest, fname)
    if path is None:
        return None
    return pd.read_csv(path, low_memory=False)


# =============================
# TRANSFORMS — person spine
# =============================
FED_PERSON_COLS = [
    "fed_person_id",
    "bioguide_id",
    "icpsr_id",
    "govtrack_id",
    "opensecrets_id",
    "fec_candidate_ids",  # JSON list — a member can hold several over a career
    "full_name",
    "given_name",
    "family_name",
    "latest_party",
    "latest_chamber",
    "latest_district",
    "state",
    "jurisdiction",
    "first_congress",
    "last_congress",
    "source_url",
    "retrieved_at",
]

FED_TERM_COLS = [
    "fed_term_id",
    "fed_person_id",
    "bioguide_id",
    "congress",
    "chamber",
    "state",
    "district",
    "party",
    "term_start",
    "term_end",
    "fec_cycle",
    "retrieved_at",
]


def _term_congresses(term: Dict[str, Any]) -> List[int]:
    """Congresses a term spans. A term normally maps to one, but appointments don't."""
    start = _clean_str(term.get("start"))
    end = _clean_str(term.get("end"))
    if not start or not end:
        return []
    lo = congress_for_year(int(start[:4]))
    hi = congress_for_year(int(end[:4]))
    # A term ending Jan 3 closes the Congress that began two years earlier; without
    # this the trailing sliver of January would add a phantom extra Congress.
    if end[5:10] <= "01-03" and hi > lo:
        hi -= 1
    return list(range(lo, hi + 1))


def build_fed_person_tables(
    legislators: List[Dict[str, Any]],
    congresses: List[int],
    state: str = STATE,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """
    Person spine + per-Congress term table for `state`'s federal delegation.

    A member's party, chamber and district all change over a 20-year window, so the
    mutable facts live in fed_term (one row per Congress served) and fed_person keeps
    only the identity + the most recent snapshot. Phase 3 joins money to fed_term via
    `fec_cycle`, not to fed_person, for exactly this reason.
    """
    retrieved_at = now_utc_iso()
    target = set(congresses)
    person_rows: List[Dict[str, Any]] = []
    term_rows: List[Dict[str, Any]] = []

    for p in legislators:
        ids = p.get("id") or {}
        bioguide = _clean_str(ids.get("bioguide"))
        if not bioguide:
            continue

        # Keep only terms in the target state AND the target Congress window.
        kept: List[Tuple[int, Dict[str, Any]]] = []
        for term in p.get("terms") or []:
            if _clean_str(term.get("state")) != state:
                continue
            for c in _term_congresses(term):
                if c in target:
                    kept.append((c, term))
        if not kept:
            continue

        fed_person_id = stable_id("fed_person", "bioguide", bioguide)
        name = p.get("name") or {}

        for congress, term in sorted(kept, key=lambda kv: kv[0]):
            district = term.get("district")
            term_rows.append(
                {
                    "fed_term_id": stable_id("fed_term", "bioguide", bioguide, congress),
                    "fed_person_id": fed_person_id,
                    "bioguide_id": bioguide,
                    "congress": congress,
                    "chamber": TERM_TYPE_TO_CHAMBER.get(_clean_str(term.get("type")) or ""),
                    "state": state,
                    # Senators have no district; at-large House seats are district 0.
                    "district": None if district is None else str(_to_int(district)),
                    "party": _clean_str(term.get("party")),
                    "term_start": _clean_str(term.get("start")),
                    "term_end": _clean_str(term.get("end")),
                    "fec_cycle": fec_cycle_for_congress(congress),
                    "retrieved_at": retrieved_at,
                }
            )

        latest_congress, latest_term = max(kept, key=lambda kv: kv[0])
        latest_district = latest_term.get("district")
        fec_ids = ids.get("fec") or []
        person_rows.append(
            {
                "fed_person_id": fed_person_id,
                "bioguide_id": bioguide,
                "icpsr_id": _to_int(ids.get("icpsr")),
                "govtrack_id": _to_int(ids.get("govtrack")),
                "opensecrets_id": _clean_str(ids.get("opensecrets")),
                "fec_candidate_ids": json.dumps(list(fec_ids)),
                "full_name": coalesce(
                    _clean_str(name.get("official_full")),
                    " ".join(x for x in [_clean_str(name.get("first")), _clean_str(name.get("last"))] if x) or None,
                ),
                "given_name": _clean_str(name.get("first")),
                "family_name": _clean_str(name.get("last")),
                "latest_party": _clean_str(latest_term.get("party")),
                "latest_chamber": TERM_TYPE_TO_CHAMBER.get(_clean_str(latest_term.get("type")) or ""),
                "latest_district": None if latest_district is None else str(_to_int(latest_district)),
                "state": state,
                "jurisdiction": JURISDICTION,
                "first_congress": min(c for c, _ in kept),
                "last_congress": latest_congress,
                "source_url": f"https://bioguide.congress.gov/search/bio/{bioguide}",
                "retrieved_at": retrieved_at,
            }
        )

    person_df = pd.DataFrame(person_rows, columns=FED_PERSON_COLS).drop_duplicates(
        subset=["bioguide_id"]
    ).reset_index(drop=True)
    term_df = pd.DataFrame(term_rows, columns=FED_TERM_COLS).drop_duplicates(
        subset=["bioguide_id", "congress"]
    ).reset_index(drop=True)
    return person_df, term_df


def build_icpsr_crosswalk(
    person_df: pd.DataFrame,
    voteview_members: pd.DataFrame,
) -> Dict[int, str]:
    """
    icpsr -> fed_person_id.

    Two independent paths, because neither alone is complete: congress-legislators
    carries an `icpsr` id for most but not all members, and Voteview's member file
    carries a `bioguide_id` for most but not all rows. Taking both and letting the
    bioguide path fill the gaps is what gets unresolved casts to zero.
    """
    crosswalk: Dict[int, str] = {}

    # Path A: congress-legislators' own icpsr id.
    for icpsr, fed_person_id in zip(person_df["icpsr_id"], person_df["fed_person_id"]):
        i = _to_int(icpsr)
        if i is not None:
            crosswalk[i] = fed_person_id

    # Path B: Voteview member rows matched on bioguide.
    by_bioguide = dict(zip(person_df["bioguide_id"], person_df["fed_person_id"]))
    if not voteview_members.empty and "bioguide_id" in voteview_members.columns:
        for icpsr, bioguide in zip(voteview_members["icpsr"], voteview_members["bioguide_id"]):
            i = _to_int(icpsr)
            b = _clean_str(bioguide)
            if i is None or b is None or i in crosswalk:
                continue
            if b in by_bioguide:
                crosswalk[i] = by_bioguide[b]

    return crosswalk


# =============================
# TRANSFORMS — bills / votes
# =============================
FED_BILL_COLS = [
    "fed_bill_id",
    "congress",
    "bill_number",
    "bill_type",
    "bill_num",
    "chamber",
    "vote_count",
    # Enrichment from govinfo BILLSTATUS (see enrich_bills). Null for PN/TREATYDOC,
    # which have no BILLSTATUS record.
    "title",
    "policy_area",
    "sponsor_bioguide_id",
    "introduced_date",
    "title_source",
    "source_url",
    "jurisdiction",
    "retrieved_at",
]

# Columns an un-enriched run must not blank out. `upsert` keeps this run's row on a
# key collision, so a --no-enrich-bills run would otherwise wipe titles that an
# earlier enriched run had already stored.
PRESERVE_ON_NULL = {
    "fed_bill": ["title", "policy_area", "sponsor_bioguide_id", "introduced_date", "title_source"],
}

FED_VOTE_EVENT_COLS = [
    "fed_vote_event_id",
    "congress",
    "chamber",
    "rollnumber",
    "fed_bill_id",
    "bill_number",
    "vote_date",
    "session",
    "clerk_rollnumber",
    "motion_text",
    "vote_question",
    "vote_result",
    "counts_yes",
    "counts_no",
    "source_url",
    "source",
    "jurisdiction",
    "retrieved_at",
]

FED_VOTE_CAST_COLS = [
    "fed_vote_cast_id",
    "fed_vote_event_id",
    # Carried on the cast itself so a row is identified by (Congress, chamber,
    # rollnumber, legislator) without trusting a surrogate — same rule as vote_cast.
    "congress",
    "chamber",
    "rollnumber",
    "fed_person_id",
    "icpsr_id",
    "bioguide_id",
    "voter_name",
    "position",
    "cast_code_raw",
    "source",
    "jurisdiction",
    "retrieved_at",
]

NATURAL_KEYS = {
    "fed_person": ["bioguide_id"],
    "fed_term": ["bioguide_id", "congress"],
    "fed_bill": ["congress", "bill_number"],
    "fed_vote_event": ["congress", "chamber", "rollnumber"],
    "fed_vote_cast": ["congress", "chamber", "rollnumber", "icpsr_id"],
}

TABLE_COLS = {
    "fed_person": FED_PERSON_COLS,
    "fed_term": FED_TERM_COLS,
    "fed_bill": FED_BILL_COLS,
    "fed_vote_event": FED_VOTE_EVENT_COLS,
    "fed_vote_cast": FED_VOTE_CAST_COLS,
}


def parse_bill_number(raw: Any) -> Tuple[Optional[str], Optional[int]]:
    """
    Voteview's `bill_number` ("HR2", "S 1", "HRES188") -> ("HR", 2) / ("S", 1).

    Returns (None, None) for procedural roll calls, which carry no bill at all —
    a large share of every Congress, so this must degrade quietly rather than raise.
    """
    s = _clean_str(raw)
    if not s:
        return None, None
    s = s.replace(" ", "").replace(".", "").upper()
    i = 0
    while i < len(s) and s[i].isalpha():
        i += 1
    bill_type, digits = s[:i], s[i:]
    if not bill_type or not digits.isdigit():
        return None, None
    return bill_type, int(digits)


# Voteview's bill_number column also carries Senate business that is NOT legislation:
# PN = presidential nomination, TREATYDOC = treaty document. They get roll calls but
# have no BILLSTATUS record, so they can never be title-enriched and they live at a
# different congress.gov path. ~21% of fed_bill rows, so this must be explicit.
NON_BILL_TYPES = {"PN", "TREATYDOC"}

# bill_type -> congress.gov URL segment.
CONGRESS_GOV_SLUGS = {
    "HR": "house-bill",
    "HRES": "house-resolution",
    "HJRES": "house-joint-resolution",
    "HCONRES": "house-concurrent-resolution",
    "S": "senate-bill",
    "SRES": "senate-resolution",
    "SJRES": "senate-joint-resolution",
    "SCONRES": "senate-concurrent-resolution",
}


def congress_gov_bill_url(congress: int, bill_type: str, bill_num: int) -> str:
    """Deep link to the measure on congress.gov, so every figure links to its source."""
    t = bill_type.upper()
    if t == "PN":
        return f"https://www.congress.gov/nomination/{congress}th-congress/{bill_num}"
    if t == "TREATYDOC":
        return f"https://www.congress.gov/treaty-document/{congress}th-congress/{bill_num}"
    slug = CONGRESS_GOV_SLUGS.get(t)
    if slug is None:
        return f"https://www.congress.gov/search?q={bill_type}{bill_num}+{congress}"
    return f"https://www.congress.gov/bill/{congress}th-congress/{slug}/{bill_num}"


def rollcall_source_url(congress: int, chamber: str, rollnumber: int, session: Any, date_str: Optional[str]) -> Optional[str]:
    """
    Primary-source link for a roll call — House Clerk or Senate.gov, not Voteview.

    The editorial rule is that every displayed figure links to its primary source, so
    these point at the official chamber record even though the data came from Voteview.
    """
    if chamber == "upper":
        sess = _to_int(session)
        if sess is None:
            return None
        return (
            f"https://www.senate.gov/legislative/LIS/roll_call_votes/"
            f"vote{congress}{sess}/vote_{congress}_{sess}_{rollnumber:05d}.htm"
        )
    if chamber == "lower":
        if not date_str:
            return None
        return f"https://clerk.house.gov/evs/{date_str[:4]}/roll{rollnumber:03d}.xml"
    return None


def build_fed_vote_tables(
    rollcalls: pd.DataFrame,
    votes: pd.DataFrame,
    icpsr_to_person: Dict[int, str],
    icpsr_to_bioguide: Dict[int, str],
    icpsr_to_name: Dict[int, str],
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """
    Voteview rollcalls + votes -> (fed_bill, fed_vote_event, fed_vote_cast).

    Every roll call in the chamber is kept as an event (so a Michigan member's vote can
    be read against the chamber total), but only *Michigan* members' casts are stored.
    That is what keeps a 10-Congress backfill in the low hundreds of thousands of rows
    instead of tens of millions.
    """
    retrieved_at = now_utc_iso()
    bill_rows: Dict[Tuple[int, str], Dict[str, Any]] = {}
    event_rows: List[Dict[str, Any]] = []
    cast_rows: List[Dict[str, Any]] = []

    for rc in rollcalls.to_dict("records"):
        congress = _to_int(rc.get("congress"))
        rollnumber = _to_int(rc.get("rollnumber"))
        chamber = VOTEVIEW_CHAMBER_TO_CHAMBER.get(_clean_str(rc.get("chamber")) or "")
        if congress is None or rollnumber is None or chamber is None:
            continue  # e.g. Voteview's "President" pseudo-chamber

        vote_date = _clean_str(rc.get("date"))
        bill_type, bill_num = parse_bill_number(rc.get("bill_number"))
        fed_bill_id = None
        bill_number = None
        if bill_type is not None and bill_num is not None:
            bill_number = f"{bill_type}{bill_num}"
            key = (congress, bill_number)
            fed_bill_id = stable_id("fed_bill", congress, bill_number)
            if key not in bill_rows:
                bill_rows[key] = {
                    "fed_bill_id": fed_bill_id,
                    "congress": congress,
                    "bill_number": bill_number,
                    "bill_type": bill_type,
                    "bill_num": bill_num,
                    "chamber": "lower" if bill_type.startswith("H") else "upper",
                    "vote_count": 0,
                    "source_url": congress_gov_bill_url(congress, bill_type, bill_num),
                    "jurisdiction": JURISDICTION,
                    "retrieved_at": retrieved_at,
                }
            bill_rows[key]["vote_count"] += 1

        event_rows.append(
            {
                "fed_vote_event_id": stable_id("fed_vote_event", congress, chamber, rollnumber),
                "congress": congress,
                "chamber": chamber,
                "rollnumber": rollnumber,
                "fed_bill_id": fed_bill_id,
                "bill_number": bill_number,
                "vote_date": vote_date,
                "session": _to_int(rc.get("session")),
                "clerk_rollnumber": _to_int(rc.get("clerk_rollnumber")),
                # dtl_desc is the long description; vote_desc the short one. Prefer the
                # short one and fall back, so the field is populated either way.
                "motion_text": coalesce(_clean_str(rc.get("vote_desc")), _clean_str(rc.get("dtl_desc"))),
                "vote_question": _clean_str(rc.get("vote_question")),
                "vote_result": _clean_str(rc.get("vote_result")),
                "counts_yes": _to_int(rc.get("yea_count")),
                "counts_no": _to_int(rc.get("nay_count")),
                "source_url": rollcall_source_url(congress, chamber, rollnumber, rc.get("session"), vote_date),
                "source": "voteview",
                "jurisdiction": JURISDICTION,
                "retrieved_at": retrieved_at,
            }
        )

    for v in votes.to_dict("records"):
        icpsr = _to_int(v.get("icpsr"))
        if icpsr is None or icpsr not in icpsr_to_person:
            continue  # not part of the delegation we're tracking
        cast_code = _to_int(v.get("cast_code"))
        if cast_code is None or cast_code == NOT_A_MEMBER_CAST_CODE:
            continue
        congress = _to_int(v.get("congress"))
        rollnumber = _to_int(v.get("rollnumber"))
        chamber = VOTEVIEW_CHAMBER_TO_CHAMBER.get(_clean_str(v.get("chamber")) or "")
        if congress is None or rollnumber is None or chamber is None:
            continue

        cast_rows.append(
            {
                "fed_vote_cast_id": stable_id("fed_vote_cast", congress, chamber, rollnumber, icpsr),
                "fed_vote_event_id": stable_id("fed_vote_event", congress, chamber, rollnumber),
                "congress": congress,
                "chamber": chamber,
                "rollnumber": rollnumber,
                "fed_person_id": icpsr_to_person.get(icpsr),
                "icpsr_id": icpsr,
                "bioguide_id": icpsr_to_bioguide.get(icpsr),
                "voter_name": icpsr_to_name.get(icpsr),
                "position": CAST_CODE_TO_POSITION.get(cast_code),
                "cast_code_raw": cast_code,
                "source": "voteview",
                "jurisdiction": JURISDICTION,
                "retrieved_at": retrieved_at,
            }
        )

    bill_df = pd.DataFrame(list(bill_rows.values()), columns=FED_BILL_COLS)
    event_df = pd.DataFrame(event_rows, columns=FED_VOTE_EVENT_COLS).drop_duplicates(
        subset=["congress", "chamber", "rollnumber"]
    )
    cast_df = pd.DataFrame(cast_rows, columns=FED_VOTE_CAST_COLS).drop_duplicates(
        subset=["congress", "chamber", "rollnumber", "icpsr_id"]
    )
    return bill_df, event_df, cast_df


# =============================
# BILL TITLE ENRICHMENT (govinfo BILLSTATUS)
# =============================
GOVINFO_BULK_BASE = "https://www.govinfo.gov/bulkdata/BILLSTATUS"

# titleType preference. "Display Title" is what congress.gov shows; the official title
# is the fallback the record always has.
_TITLE_TYPE_PRIORITY = ("Display Title", "Official Title as Introduced")


def parse_billstatus_xml(xml_bytes: bytes) -> Dict[str, Any]:
    """
    Pull the display fields out of one BILLSTATUS record.

    Returns {} for anything unparseable — a malformed record in a 30 MB zip must not
    abort a 10-Congress enrichment run.
    """
    try:
        bill = ET.fromstring(xml_bytes).find("bill")
    except ET.ParseError:
        return {}
    if bill is None:
        return {}

    def text(node: Optional[ET.Element]) -> Optional[str]:
        return _clean_str(node.text) if node is not None else None

    # Prefer an explicitly typed title, then the bill-level <title>.
    by_type: Dict[str, str] = {}
    titles = bill.find("titles")
    if titles is not None:
        for item in titles:
            ttype = text(item.find("titleType"))
            tval = text(item.find("title"))
            if ttype and tval:
                by_type.setdefault(ttype, tval)

    title = None
    title_source = None
    for pref in _TITLE_TYPE_PRIORITY:
        if pref in by_type:
            title, title_source = by_type[pref], pref
            break
    if title is None:
        title = text(bill.find("title"))
        title_source = "billStatus/bill/title" if title else None

    sponsors = bill.find("sponsors")
    sponsor = None
    if sponsors is not None and len(sponsors):
        sponsor = text(sponsors[0].find("bioguideId"))

    policy_area = bill.find("policyArea")

    return {
        "title": title,
        "title_source": title_source,
        "policy_area": text(policy_area.find("name")) if policy_area is not None else None,
        "sponsor_bioguide_id": sponsor,
        "introduced_date": text(bill.find("introducedDate")),
    }


def enrich_bills(bill_df: pd.DataFrame, dl: Downloader, verbose: bool = True) -> pd.DataFrame:
    """
    Fill title / policy_area / sponsor / introduced_date from govinfo BILLSTATUS.

    Keyless and bulk: one zip per (Congress, bill type) rather than ~6k individual
    requests. Zips are cached under data/raw/federal/billstatus (git-ignored), so this
    is a one-time cost and re-runs are free.

    PN and TREATYDOC rows are skipped — they are nominations and treaty documents, not
    legislation, and have no BILLSTATUS record at all.
    """
    if bill_df.empty:
        return bill_df

    out = bill_df.copy()
    for col in ("title", "policy_area", "sponsor_bioguide_id", "introduced_date", "title_source"):
        if col not in out.columns:
            out[col] = None

    enrichable = out[~out["bill_type"].isin(NON_BILL_TYPES)]
    combos = sorted({(int(c), str(t)) for c, t in zip(enrichable["congress"], enrichable["bill_type"])})
    if verbose:
        skipped = len(out) - len(enrichable)
        print(f"\nEnriching bill titles from govinfo BILLSTATUS — {len(combos)} archives "
              f"({len(enrichable):,} measures; {skipped:,} PN/TREATYDOC skipped, no BILLSTATUS)")

    # (congress, bill_type, bill_num) -> parsed fields
    found: Dict[Tuple[int, str, int], Dict[str, Any]] = {}
    wanted_by_combo: Dict[Tuple[int, str], Set[int]] = {}
    for c, t, n in zip(enrichable["congress"], enrichable["bill_type"], enrichable["bill_num"]):
        wanted_by_combo.setdefault((int(c), str(t)), set()).add(int(n))

    for congress, bill_type in combos:
        slug = bill_type.lower()
        fname = f"BILLSTATUS-{congress}-{slug}.zip"
        dest = RAW_DIR / "billstatus" / fname
        try:
            path = dl.fetch(f"{GOVINFO_BULK_BASE}/{congress}/{slug}/{fname}", dest, fname, stream=True)
        except Exception as e:
            print(f"  [{congress} {bill_type}] download failed: {e}")
            continue
        if path is None:
            if verbose:
                print(f"  [{congress} {bill_type}] no BILLSTATUS archive published")
            continue

        wanted = wanted_by_combo.get((congress, bill_type), set())
        hits = 0
        try:
            with zipfile.ZipFile(path) as z:
                for num in wanted:
                    member = f"BILLSTATUS-{congress}{slug}{num}.xml"
                    try:
                        raw = z.read(member)
                    except KeyError:
                        continue
                    parsed = parse_billstatus_xml(raw)
                    if parsed.get("title"):
                        found[(congress, bill_type, num)] = parsed
                        hits += 1
        except zipfile.BadZipFile:
            # A truncated cache file: drop it so the next run re-downloads cleanly.
            print(f"  [{congress} {bill_type}] corrupt archive, removing from cache")
            path.unlink(missing_ok=True)
            continue

        if verbose:
            print(f"  [{congress} {bill_type}] {hits}/{len(wanted)} titles")
        time.sleep(SLEEP_SECS)

    keys = list(zip(out["congress"], out["bill_type"], out["bill_num"]))
    for col in ("title", "policy_area", "sponsor_bioguide_id", "introduced_date", "title_source"):
        out[col] = [
            found.get((int(c), str(t), int(n)), {}).get(col) if pd.notna(n) else None
            for c, t, n in keys
        ]
    return out


# =============================
# MERGE (incremental upsert)
# =============================
def read_stored_table(name: str, columns: List[str], key: List[str]) -> pd.DataFrame:
    """
    Load a stored curated Parquet, conformed to `columns`.

    Generic over the table so ingest_fec can reuse it rather than growing a third
    copy of this logic (ingest_legiscan has the first).
    """
    path = CURATED_DIR / f"{name}.parquet"
    if not path.exists():
        return pd.DataFrame(columns=columns)
    stored = pd.read_parquet(path)

    key_missing = [c for c in key if c not in stored.columns]
    if key_missing and not stored.empty:
        raise RuntimeError(
            f"Stored {name}.parquet is missing its natural key {key_missing}. "
            "Merging it would collapse every stored row onto one null key. "
            "Rebuild it with --rebuild if the stored rows are disposable."
        )
    return stored.reindex(columns=columns)


def merge_table(
    name: str,
    new_df: pd.DataFrame,
    columns: List[str],
    key: List[str],
    preserve: Optional[List[str]] = None,
) -> pd.DataFrame:
    """
    Merge this run's rows into the stored table on its natural key.

    Same contract as ingest_legiscan.upsert: a narrow run extends stored coverage
    rather than truncating it. `preserve` names columns where a stored non-null value
    survives a run that produced a null (e.g. bill titles on an un-enriched run).
    """
    new_df = new_df.reindex(columns=columns)

    stored = read_stored_table(name, columns, key)
    if stored.empty:
        return new_df.reset_index(drop=True)

    combined = pd.concat([stored, new_df], ignore_index=True)

    keep = [c for c in (preserve or []) if c in combined.columns]
    if keep:
        combined[keep] = combined.groupby(key, dropna=False)[keep].ffill()

    # keep="last" => this run's version of a row wins over the stored one.
    return combined.drop_duplicates(subset=key, keep="last").reset_index(drop=True)


def read_stored(name: str, columns: List[str]) -> pd.DataFrame:
    """Table-aware wrapper over read_stored_table for this module's tables."""
    return read_stored_table(name, columns, NATURAL_KEYS[name])


def upsert(name: str, new_df: pd.DataFrame) -> pd.DataFrame:
    """Table-aware wrapper over merge_table for this module's tables."""
    return merge_table(
        name,
        new_df,
        TABLE_COLS[name],
        NATURAL_KEYS[name],
        PRESERVE_ON_NULL.get(name),
    )


def sort_curated(name: str, df: pd.DataFrame) -> pd.DataFrame:
    """Deterministic row order so re-runs produce reviewable Parquet diffs."""
    orders = {
        "fed_person": ["bioguide_id"],
        "fed_term": ["congress", "bioguide_id"],
        "fed_bill": ["congress", "bill_number"],
        "fed_vote_event": ["congress", "chamber", "rollnumber"],
        "fed_vote_cast": ["congress", "chamber", "rollnumber", "icpsr_id"],
    }
    by = [c for c in orders[name] if c in df.columns]
    if not by or df.empty:
        return df.reset_index(drop=True)
    return df.sort_values(by, kind="stable").reset_index(drop=True)


# =============================
# OUTPUT
# =============================
# Cross-jurisdiction reads. Views (not tables) so neither ingest can clobber the other:
# ingest_legiscan replaces the state tables wholesale, and these are rebuilt from
# whatever both sides currently hold.
UNION_VIEWS = {
    "person_all": """
        CREATE VIEW person_all AS
        SELECT person_id AS id, 'mi-state' AS jurisdiction, full_name, primary_party AS party,
               chamber, district_label AS district, source_url
          FROM person
        UNION ALL
        SELECT fed_person_id AS id, jurisdiction, full_name, latest_party AS party,
               latest_chamber AS chamber, latest_district AS district, source_url
          FROM fed_person
    """,
    "vote_event_all": """
        CREATE VIEW vote_event_all AS
        SELECT vote_event_id AS id, 'mi-state' AS jurisdiction, vote_date, chamber,
               motion_text, result AS vote_result, counts_yes, counts_no, source_url
          FROM vote_event
        UNION ALL
        SELECT fed_vote_event_id AS id, jurisdiction, vote_date, chamber,
               motion_text, vote_result, counts_yes, counts_no, source_url
          FROM fed_vote_event
    """,
    "vote_cast_all": """
        CREATE VIEW vote_cast_all AS
        SELECT vote_cast_id AS id, 'mi-state' AS jurisdiction, vote_event_id AS event_id,
               person_id, voter_name, position
          FROM vote_cast
        UNION ALL
        SELECT fed_vote_cast_id AS id, jurisdiction, fed_vote_event_id AS event_id,
               fed_person_id AS person_id, voter_name, position
          FROM fed_vote_cast
    """,
}


def load_sqlite(tables: Dict[str, pd.DataFrame]) -> None:
    """Replace the fed_* tables only. The state tables are not touched."""
    con = sqlite3.connect(str(DB_PATH))
    try:
        for name, df in tables.items():
            df.to_sql(name, con, if_exists="replace", index=False)

        cur = con.cursor()
        for stmt in (
            "CREATE INDEX IF NOT EXISTS idx_fed_cast_event ON fed_vote_cast(fed_vote_event_id)",
            "CREATE INDEX IF NOT EXISTS idx_fed_cast_person ON fed_vote_cast(fed_person_id)",
            "CREATE INDEX IF NOT EXISTS idx_fed_cast_congress ON fed_vote_cast(congress, chamber, rollnumber)",
            "CREATE INDEX IF NOT EXISTS idx_fed_event_bill ON fed_vote_event(fed_bill_id)",
            "CREATE INDEX IF NOT EXISTS idx_fed_term_person ON fed_term(fed_person_id, congress)",
            "CREATE INDEX IF NOT EXISTS idx_fed_term_cycle ON fed_term(fec_cycle)",
            "CREATE INDEX IF NOT EXISTS idx_fed_person_bioguide ON fed_person(bioguide_id)",
        ):
            cur.execute(stmt)

        # The union views depend on the state tables; skip them on a federal-only DB
        # rather than failing the whole run.
        have = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for view, ddl in UNION_VIEWS.items():
            cur.execute(f"DROP VIEW IF EXISTS {view}")
            if {"person", "vote_event", "vote_cast"} <= have:
                cur.execute(ddl)
        con.commit()
    finally:
        con.close()


# =============================
# MAIN
# =============================
def parse_args() -> argparse.Namespace:
    current = congress_for_year(date.today().year)
    p = argparse.ArgumentParser(description="Federal ingest — MI US House + Senate roll calls and bills.")
    p.add_argument("--end-congress", type=int, default=current, help=f"Newest Congress to ingest (default: current, {current}).")
    p.add_argument("--start-congress", type=int, default=None, help=f"Oldest Congress to ingest (default: end - {DEFAULT_N_CONGRESSES - 1}).")
    p.add_argument("--state", type=str, default=STATE, help="Two-letter state (default MI).")
    p.add_argument("--refresh", action="store_true", help="Re-download cached source files instead of reusing data/raw/federal.")
    p.add_argument("--rebuild", action="store_true", help="Discard stored curated fed_* rows and rebuild from this run alone.")
    p.add_argument(
        "--no-enrich-bills",
        action="store_true",
        help="Skip govinfo BILLSTATUS title/policy-area enrichment (~500 MB of archives on "
             "first run; cached afterwards). Stored titles are preserved, not blanked.",
    )
    return p.parse_args()


def main() -> None:
    args = parse_args()
    state = args.state.upper()
    end_congress = args.end_congress
    start_congress = args.start_congress if args.start_congress is not None else end_congress - (DEFAULT_N_CONGRESSES - 1)
    if start_congress > end_congress:
        raise SystemExit(f"--start-congress ({start_congress}) is after --end-congress ({end_congress}).")
    congresses = list(range(start_congress, end_congress + 1))

    ensure_dirs()
    acquire_lock()
    errors_log = RAW_DIR / "ingest_errors.log"
    try:
        dl = Downloader(refresh=args.refresh)
        print(
            f"Federal ingest — {state} delegation, Congresses {start_congress}-{end_congress} "
            f"({congress_start_year(start_congress)}-{congress_end_year(end_congress)}), "
            f"FEC cycles {fec_cycle_for_congress(start_congress)}-{fec_cycle_for_congress(end_congress)}"
        )

        # ---- Person spine ----
        print("\nFetching congress-legislators (current + historical)...")
        legislators = fetch_congress_legislators(dl)
        print(f"  legislators in file: {len(legislators):,}")
        person_df, term_df = build_fed_person_tables(legislators, congresses, state=state)
        print(f"  {state} federal members in window: {len(person_df)} | term-Congress rows: {len(term_df)}")
        if person_df.empty:
            raise RuntimeError(
                f"No {state} federal legislators found for Congresses {start_congress}-{end_congress}. "
                "Refusing to write empty fed_* tables."
            )

        with_fec = int((person_df["fec_candidate_ids"] != "[]").sum())
        print(f"  with FEC candidate id (Phase 3 join): {with_fec}/{len(person_df)}")

        # ---- Roll calls + casts, per Congress per chamber ----
        all_members: List[pd.DataFrame] = []
        all_rollcalls: List[pd.DataFrame] = []
        all_votes: List[pd.DataFrame] = []

        for congress in congresses:
            for letter, label in (("H", "House"), ("S", "Senate")):
                try:
                    members = fetch_voteview(dl, "members", congress, letter)
                    rollcalls = fetch_voteview(dl, "rollcalls", congress, letter)
                    votes = fetch_voteview(dl, "votes", congress, letter)
                except Exception as e:
                    append_line(errors_log, f"EXC\tvoteview_{letter}{congress}\t{e!r}")
                    print(f"  [{congress} {label}] fetch failed: {e}")
                    continue
                if rollcalls is None or votes is None:
                    print(f"  [{congress} {label}] not published yet — skipped")
                    continue
                if members is not None:
                    all_members.append(members)
                all_rollcalls.append(rollcalls)
                all_votes.append(votes)
                print(f"  [{congress} {label}] rollcalls={len(rollcalls):,} votes={len(votes):,}")
                time.sleep(SLEEP_SECS)

        if not all_rollcalls:
            raise RuntimeError("No Voteview roll-call data retrieved — aborting before writing.")

        members_df = pd.concat(all_members, ignore_index=True) if all_members else pd.DataFrame()
        rollcalls_df = pd.concat(all_rollcalls, ignore_index=True)
        votes_df = pd.concat(all_votes, ignore_index=True)

        # ---- Crosswalk ----
        icpsr_to_person = build_icpsr_crosswalk(person_df, members_df)
        icpsr_to_bioguide: Dict[int, str] = {}
        icpsr_to_name: Dict[int, str] = {}
        if not members_df.empty:
            state_members = members_df[members_df["state_abbrev"] == state]
            for icpsr, bioguide, bioname in zip(
                state_members["icpsr"], state_members.get("bioguide_id", []), state_members["bioname"]
            ):
                i = _to_int(icpsr)
                if i is None:
                    continue
                icpsr_to_bioguide.setdefault(i, _clean_str(bioguide))
                icpsr_to_name.setdefault(i, _clean_str(bioname))
        print(f"\nCrosswalk: {len(icpsr_to_person)} ICPSR ids -> fed_person")

        # Voteview ICPSR ids seen for this state that we could not resolve to a person.
        if not members_df.empty:
            seen = {
                _to_int(i)
                for i, ch in zip(members_df["icpsr"], members_df["chamber"])
                if ch in VOTEVIEW_CHAMBER_TO_CHAMBER
            }
            state_seen = {
                _to_int(i)
                for i, s, ch in zip(members_df["icpsr"], members_df["state_abbrev"], members_df["chamber"])
                if s == state and ch in VOTEVIEW_CHAMBER_TO_CHAMBER
            }
            unresolved = {i for i in state_seen if i is not None and i not in icpsr_to_person}
            if unresolved:
                print(f"  WARNING: {len(unresolved)} {state} ICPSR ids unresolved: {sorted(unresolved)[:10]}")
                append_line(errors_log, f"UNRESOLVED_ICPSR\t{sorted(unresolved)}")
            del seen

        # ---- Build ----
        bill_df, event_df, cast_df = build_fed_vote_tables(
            rollcalls_df, votes_df, icpsr_to_person, icpsr_to_bioguide, icpsr_to_name
        )
        if not args.no_enrich_bills:
            bill_df = enrich_bills(bill_df, dl)

        fetched = {
            "fed_bill": len(bill_df),
            "fed_vote_event": len(event_df),
            "fed_vote_cast": len(cast_df),
        }

        tables = {
            "fed_person": person_df,
            "fed_term": term_df,
            "fed_bill": bill_df,
            "fed_vote_event": event_df,
            "fed_vote_cast": cast_df,
        }

        # ---- Merge into stored coverage ----
        if args.rebuild:
            print("\n--rebuild: discarding stored curated fed_* rows.")
        else:
            print("\nMerging into stored curated tables...")
            tables = {name: upsert(name, df) for name, df in tables.items()}

        tables = {name: sort_curated(name, df) for name, df in tables.items()}

        # ---- QA ----
        cast = tables["fed_vote_cast"]
        event = tables["fed_vote_event"]
        unknown = int(cast["fed_person_id"].isna().sum()) if len(cast) else 0
        orphans = int((~cast["fed_vote_event_id"].isin(event["fed_vote_event_id"])).sum()) if len(cast) else 0

        print("\nQA (this run -> stored total):")
        for name, df in tables.items():
            got = fetched.get(name)
            print(f"  {name:<16} {('%6d ->' % got) if got is not None else '         ':>10} {len(df):>8,}")
        print(f"  fed_vote_cast with unknown fed_person_id: {unknown}")
        print(f"  fed_vote_cast orphaned from fed_vote_event: {orphans}")

        bills = tables["fed_bill"]
        if len(bills) and "title" in bills.columns:
            legislation = bills[~bills["bill_type"].isin(NON_BILL_TYPES)]
            titled = int(legislation["title"].notna().sum())
            pct = (100.0 * titled / len(legislation)) if len(legislation) else 0.0
            print(f"  fed_bill titled: {titled:,}/{len(legislation):,} legislation ({pct:.1f}%) "
                  f"| {len(bills) - len(legislation):,} PN/TREATYDOC have no BILLSTATUS")
            print(f"  fed_bill with policy_area: {int(bills['policy_area'].notna().sum()):,}")
        if len(cast):
            print("\n  casts by position:")
            print(cast["position"].value_counts(dropna=False).to_string())
            print("\n  casts by chamber:")
            print(cast["chamber"].value_counts(dropna=False).to_string())

        for name, df in tables.items():
            write_parquet(df, name)
        print("\nWrote Parquet to", CURATED_DIR)

        load_sqlite(tables)
        print("Loaded SQLite:", DB_PATH)
    finally:
        release_lock()


if __name__ == "__main__":
    main()
