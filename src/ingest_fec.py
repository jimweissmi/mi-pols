r"""
FEC ingest — who funds Michigan's congressional delegation (Phase 3).

Committee-to-candidate money for the same 10 Congresses the federal vote tables cover,
joined to `fed_person` on the FEC candidate ids that `ingest_federal` already stored.

Source: FEC **bulk downloads** (https://www.fec.gov/data/browse-data/?tab=bulk-data),
pipe-delimited and headerless, keyless like the rest of the federal pipeline:

  cn{yy}    candidate master        — name / party / office / district per cycle
  ccl{yy}   candidate-committee link— which committees belong to a candidate
  cm{yy}    committee master        — committee name and CONNECTED_ORG_NM (the
                                      sponsoring org, i.e. who is actually behind a PAC)
  pas2{yy}  committee -> candidate  — the itemized money itself

    python src\ingest_fec.py                  # cycles 2006-2024
    python src\ingest_fec.py --cycles 2024    # one cycle

WHAT THIS TABLE IS NOT
----------------------
`pas2` is *committee* money. It is not the whole picture: individual donors give
directly to a campaign and are itemized in the `indiv` bulk file, which is ~4 GB for
the 2024 cycle alone (~15 GB across ten). Those are deliberately out of scope here;
see the README for the OpenFEC `schedule_a` route, which needs an api.data.gov key.

Read `direction` before summing anything. FEC transaction types mix three different
kinds of money that a naive SUM(transaction_amt) would silently merge:

  contribution         24K/24Z/... money TO the campaign
  independent_for      24E/24F     spent supporting them, NOT campaign-controlled
  independent_against  24A/24N     spent to DEFEAT them

Summing all of it and calling the result "funding" would report money spent to beat a
member as money backing them. `contribution_amt` exists precisely so the common case
cannot get this wrong by accident.
"""
from __future__ import annotations

import argparse
import io
import json
import sqlite3
import time
import zipfile
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Optional, Set, Tuple

import pandas as pd

from ingest_mi_votes import (  # noqa: E402
    now_utc_iso,
    stable_id,
    write_parquet,
    PROJECT_ROOT,
    CURATED_DIR,
    DB_PATH,
)
from ingest_federal import (  # noqa: E402
    Downloader,
    JURISDICTION,
    _clean_str,
    _to_int,
    acquire_lock,
    congress_for_year,
    fec_cycle_for_congress,
    merge_table,
    release_lock,
)

# =============================
# CONFIG
# =============================
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "fec"
FEC_BULK_BASE = "https://www.fec.gov/files/bulk-downloads"

DEFAULT_N_CONGRESSES = 10
SLEEP_SECS = 0.4

# Bulk files ship headerless; these are FEC's published layouts
# (fec.gov/files/bulk-downloads/data_dictionaries/<name>_header_file.csv).
CN_COLS = [
    "CAND_ID", "CAND_NAME", "CAND_PTY_AFFILIATION", "CAND_ELECTION_YR", "CAND_OFFICE_ST",
    "CAND_OFFICE", "CAND_OFFICE_DISTRICT", "CAND_ICI", "CAND_STATUS", "CAND_PCC",
    "CAND_ST1", "CAND_ST2", "CAND_CITY", "CAND_ST", "CAND_ZIP",
]
CCL_COLS = ["CAND_ID", "CAND_ELECTION_YR", "FEC_ELECTION_YR", "CMTE_ID", "CMTE_TP", "CMTE_DSGN", "LINKAGE_ID"]
CM_COLS = [
    "CMTE_ID", "CMTE_NM", "TRES_NM", "CMTE_ST1", "CMTE_ST2", "CMTE_CITY", "CMTE_ST",
    "CMTE_ZIP", "CMTE_DSGN", "CMTE_TP", "CMTE_PTY_AFFILIATION", "CMTE_FILING_FREQ",
    "ORG_TP", "CONNECTED_ORG_NM", "CAND_ID",
]
PAS2_COLS = [
    "CMTE_ID", "AMNDT_IND", "RPT_TP", "TRANSACTION_PGI", "IMAGE_NUM", "TRANSACTION_TP",
    "ENTITY_TP", "NAME", "CITY", "STATE", "ZIP_CODE", "EMPLOYER", "OCCUPATION",
    "TRANSACTION_DT", "TRANSACTION_AMT", "OTHER_ID", "CAND_ID", "TRAN_ID", "FILE_NUM",
    "MEMO_CD", "MEMO_TEXT", "SUB_ID",
]

# FEC transaction type -> what the money actually IS.
# Verified against fec.gov/campaign-finance-data/transaction-type-code-descriptions.
# 24A and 24N are spending AGAINST the candidate; folding them into a funding total
# would invert their meaning, so the classification is explicit and tested.
TRANSACTION_DIRECTION = {
    "24K": "contribution",          # contribution made to nonaffiliated committee
    "24Z": "contribution",          # in-kind contribution made to registered filer
    "24P": "contribution",          # contribution to possible federal candidate
    "24U": "contribution",          # contribution made to unregistered entity
    "24T": "contribution",          # earmarked contribution passed on (treasury out)
    "24E": "independent_for",       # independent expenditure ADVOCATING election
    "24F": "independent_for",       # communication cost FOR candidate
    "24A": "independent_against",   # independent expenditure OPPOSING election
    "24N": "independent_against",   # communication cost AGAINST candidate
    "24C": "coordinated_party",     # coordinated party expenditure
    "24G": "other",                 # transfer out to affiliated committee
    "24H": "other",                 # honorarium to candidate
    "24I": "other",                 # earmarked check passed on (intermediary out)
    "24R": "other",                 # election recount disbursement
}

# Only this direction is real campaign funding. Kept as a named constant so the
# curated `contribution_amt` column and the QA totals can never drift apart.
FUNDING_DIRECTION = "contribution"


# =============================
# HELPERS
# =============================
def ensure_dirs() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    CURATED_DIR.mkdir(parents=True, exist_ok=True)


def classify_transaction(transaction_tp: Any) -> str:
    """
    FEC transaction type -> direction. Unknown codes become "other" rather than being
    guessed into a funding bucket.
    """
    t = (_clean_str(transaction_tp) or "").upper()
    return TRANSACTION_DIRECTION.get(t, "other")


def parse_fec_date(value: Any) -> Optional[str]:
    """FEC's MMDDYYYY -> ISO YYYY-MM-DD. Blank/garbage dates yield None."""
    s = _clean_str(value)
    if not s or len(s) != 8 or not s.isdigit():
        return None
    mm, dd, yyyy = s[:2], s[2:4], s[4:]
    if not ("01" <= mm <= "12") or not ("01" <= dd <= "31"):
        return None
    return f"{yyyy}-{mm}-{dd}"


def parse_amount(value: Any) -> Optional[float]:
    """
    Transaction amount as a float.

    Negative values are real — refunds and redesignations — and are kept so totals
    net correctly. Never abs() these.
    """
    s = _clean_str(value)
    if s is None:
        return None
    try:
        return float(s)
    except ValueError:
        return None


def cycle_for_year(year: int) -> int:
    """FEC cycles are the even year of a two-year period; 2023 files under 2024."""
    return year if year % 2 == 0 else year + 1


def cycles_for_congresses(congresses: Iterable[int]) -> List[int]:
    return sorted({fec_cycle_for_congress(c) for c in congresses})


def candidate_id_index(fed_person: pd.DataFrame) -> Dict[str, str]:
    """
    FEC candidate id -> fed_person_id.

    `fed_person.fec_candidate_ids` is a JSON list because a member accumulates several
    over a career (a House id, then a Senate id, sometimes a re-registered one). All of
    them must resolve to the same person or their money splits across phantom people.
    """
    out: Dict[str, str] = {}
    for raw, pid in zip(fed_person["fec_candidate_ids"], fed_person["fed_person_id"]):
        try:
            ids = json.loads(raw) if isinstance(raw, str) else (raw or [])
        except (TypeError, ValueError):
            continue
        for cid in ids:
            c = _clean_str(cid)
            if c:
                out[c.upper()] = pid
    return out


# =============================
# DOWNLOAD / READ
# =============================
def fetch_bulk(dl: Downloader, kind: str, cycle: int) -> Optional[Path]:
    """Download one FEC bulk zip for a cycle. `kind` is cn | ccl | cm | pas2."""
    yy = f"{cycle % 100:02d}"
    fname = f"{kind}{yy}.zip"
    dest = RAW_DIR / str(cycle) / fname
    return dl.fetch(f"{FEC_BULK_BASE}/{cycle}/{fname}", dest, fname, stream=True)


def iter_bulk_rows(path: Path, columns: List[str]) -> Iterator[Dict[str, str]]:
    """
    Stream a pipe-delimited FEC bulk file out of its zip, one dict per row.

    Streamed rather than read into a DataFrame: pas2 is ~700k rows per cycle and we
    keep well under 2% of it, so materialising the whole file is pure waste.
    """
    with zipfile.ZipFile(path) as z:
        names = z.namelist()
        if not names:
            return
        with z.open(names[0]) as fh:
            for raw in io.TextIOWrapper(fh, encoding="utf-8", errors="replace"):
                parts = raw.rstrip("\r\n").split("|")
                if len(parts) < len(columns):
                    continue
                yield dict(zip(columns, parts))


# =============================
# SCHEMAS
# =============================
FEC_CANDIDATE_COLS = [
    "fec_candidate_id",
    "fed_person_id",
    "cand_id",
    "cycle",
    "cand_name",
    "party",
    "office",
    "office_state",
    "office_district",
    "incumbent_challenger",
    "principal_committee_id",
    "jurisdiction",
    "retrieved_at",
]

FEC_COMMITTEE_COLS = [
    "fec_committee_id",
    "cmte_id",
    "cycle",
    "cmte_name",
    "cmte_type",
    "cmte_designation",
    "party",
    "org_type",
    "connected_org_name",
    "linked_cand_id",
    "source_url",
    "jurisdiction",
    "retrieved_at",
]

# ccl: which committees a tracked candidate controls. Needed to tell a member's own
# committee transferring money from an outside donor giving it.
FEC_CANDIDATE_COMMITTEE_COLS = [
    "fec_cand_cmte_id",
    "cand_id",
    "cmte_id",
    "cycle",
    "fed_person_id",
    "cmte_type",
    "cmte_designation",
    "retrieved_at",
]

FEC_CONTRIBUTION_COLS = [
    "fec_contribution_id",
    "sub_id",
    "cycle",
    "fed_person_id",
    "cand_id",
    # THE DONOR is the filing committee, cmte_id. Its name and sponsoring org are
    # looked up in `cm` (see attach_committee_identity) — they are NOT in the pas2 row.
    "cmte_id",
    "contributor_name",
    "contributor_connected_org",
    # pas2's NAME/ENTITY_TP/CITY/STATE describe the *payee*, not the donor: the
    # candidate's own committee on a contribution, or a vendor on an independent
    # expenditure ("MAJORITY STRATEGIES"). Naming these "contributor_*" made the donor
    # views report recipients as donors, so they are explicitly recipient_*.
    "recipient_name",
    "recipient_entity_type",
    "recipient_city",
    "recipient_state",
    "transaction_tp",
    "direction",
    "transaction_amt",
    # Non-null ONLY for direction == "contribution". This is the column to sum for
    # "who funded them"; transaction_amt alone mixes in money spent to defeat them.
    "contribution_amt",
    "is_self_committee",
    "transaction_date",
    "source_url",
    "jurisdiction",
    "retrieved_at",
]

NATURAL_KEYS = {
    "fec_candidate": ["cand_id", "cycle"],
    "fec_committee": ["cmte_id", "cycle"],
    "fec_candidate_committee": ["cand_id", "cmte_id", "cycle"],
    "fec_contribution": ["sub_id"],
}

TABLE_COLS = {
    "fec_candidate": FEC_CANDIDATE_COLS,
    "fec_committee": FEC_COMMITTEE_COLS,
    "fec_candidate_committee": FEC_CANDIDATE_COMMITTEE_COLS,
    "fec_contribution": FEC_CONTRIBUTION_COLS,
}


def fec_committee_url(cmte_id: str, cycle: int) -> str:
    return f"https://www.fec.gov/data/committee/{cmte_id}/?cycle={cycle}"


def fec_candidate_url(cand_id: str, cycle: int) -> str:
    return f"https://www.fec.gov/data/candidate/{cand_id}/?cycle={cycle}"


# =============================
# TRANSFORMS
# =============================
def build_candidate_table(rows: Iterable[Dict[str, str]], cycle: int, cand_index: Dict[str, str]) -> pd.DataFrame:
    retrieved_at = now_utc_iso()
    out = []
    for r in rows:
        cand_id = (_clean_str(r.get("CAND_ID")) or "").upper()
        if cand_id not in cand_index:
            continue
        out.append(
            {
                "fec_candidate_id": stable_id("fec_candidate", cand_id, cycle),
                "fed_person_id": cand_index[cand_id],
                "cand_id": cand_id,
                "cycle": cycle,
                "cand_name": _clean_str(r.get("CAND_NAME")),
                "party": _clean_str(r.get("CAND_PTY_AFFILIATION")),
                "office": _clean_str(r.get("CAND_OFFICE")),
                "office_state": _clean_str(r.get("CAND_OFFICE_ST")),
                "office_district": _clean_str(r.get("CAND_OFFICE_DISTRICT")),
                "incumbent_challenger": _clean_str(r.get("CAND_ICI")),
                "principal_committee_id": _clean_str(r.get("CAND_PCC")),
                "jurisdiction": JURISDICTION,
                "retrieved_at": retrieved_at,
            }
        )
    return pd.DataFrame(out, columns=FEC_CANDIDATE_COLS).drop_duplicates(subset=["cand_id", "cycle"])


def build_candidate_committee_table(
    rows: Iterable[Dict[str, str]], cycle: int, cand_index: Dict[str, str]
) -> Tuple[pd.DataFrame, Set[str]]:
    """ccl rows for tracked candidates. Returns (table, set of their committee ids)."""
    retrieved_at = now_utc_iso()
    out = []
    self_cmtes: Set[str] = set()
    for r in rows:
        cand_id = (_clean_str(r.get("CAND_ID")) or "").upper()
        if cand_id not in cand_index:
            continue
        cmte_id = (_clean_str(r.get("CMTE_ID")) or "").upper()
        if not cmte_id:
            continue
        self_cmtes.add(cmte_id)
        out.append(
            {
                "fec_cand_cmte_id": stable_id("fec_cand_cmte", cand_id, cmte_id, cycle),
                "cand_id": cand_id,
                "cmte_id": cmte_id,
                "cycle": cycle,
                "fed_person_id": cand_index[cand_id],
                "cmte_type": _clean_str(r.get("CMTE_TP")),
                "cmte_designation": _clean_str(r.get("CMTE_DSGN")),
                "retrieved_at": retrieved_at,
            }
        )
    df = pd.DataFrame(out, columns=FEC_CANDIDATE_COMMITTEE_COLS).drop_duplicates(
        subset=["cand_id", "cmte_id", "cycle"]
    )
    return df, self_cmtes


def build_committee_table(rows: Iterable[Dict[str, str]], cycle: int, wanted: Set[str]) -> pd.DataFrame:
    """cm rows for committees that actually appear in our contributions."""
    retrieved_at = now_utc_iso()
    out = []
    for r in rows:
        cmte_id = (_clean_str(r.get("CMTE_ID")) or "").upper()
        if cmte_id not in wanted:
            continue
        out.append(
            {
                "fec_committee_id": stable_id("fec_committee", cmte_id, cycle),
                "cmte_id": cmte_id,
                "cycle": cycle,
                "cmte_name": _clean_str(r.get("CMTE_NM")),
                "cmte_type": _clean_str(r.get("CMTE_TP")),
                "cmte_designation": _clean_str(r.get("CMTE_DSGN")),
                "party": _clean_str(r.get("CMTE_PTY_AFFILIATION")),
                "org_type": _clean_str(r.get("ORG_TP")),
                "connected_org_name": _clean_str(r.get("CONNECTED_ORG_NM")),
                "linked_cand_id": _clean_str(r.get("CAND_ID")),
                "source_url": fec_committee_url(cmte_id, cycle),
                "jurisdiction": JURISDICTION,
                "retrieved_at": retrieved_at,
            }
        )
    return pd.DataFrame(out, columns=FEC_COMMITTEE_COLS).drop_duplicates(subset=["cmte_id", "cycle"])


def build_contribution_table(
    rows: Iterable[Dict[str, str]],
    cycle: int,
    cand_index: Dict[str, str],
    self_cmtes: Optional[Set[str]] = None,
) -> pd.DataFrame:
    """
    pas2 rows for tracked candidates, with the money classified by direction.

    `contribution_amt` is populated only for real contributions, so the ordinary
    "sum what this donor gave" query cannot accidentally include independent
    expenditures made to defeat the member.
    """
    retrieved_at = now_utc_iso()
    self_cmtes = self_cmtes or set()
    out = []
    for r in rows:
        cand_id = (_clean_str(r.get("CAND_ID")) or "").upper()
        fed_person_id = cand_index.get(cand_id)
        if fed_person_id is None:
            continue

        sub_id = _clean_str(r.get("SUB_ID"))
        if not sub_id:
            continue

        cmte_id = (_clean_str(r.get("CMTE_ID")) or "").upper()
        direction = classify_transaction(r.get("TRANSACTION_TP"))
        amount = parse_amount(r.get("TRANSACTION_AMT"))

        out.append(
            {
                "fec_contribution_id": stable_id("fec_contribution", sub_id),
                "sub_id": sub_id,
                "cycle": cycle,
                "fed_person_id": fed_person_id,
                "cand_id": cand_id,
                "cmte_id": cmte_id,
                # Both filled from `cm` by attach_committee_identity — the pas2 row
                # carries no name for the committee that actually gave the money.
                "contributor_name": None,
                "contributor_connected_org": None,
                "recipient_name": _clean_str(r.get("NAME")),
                "recipient_entity_type": _clean_str(r.get("ENTITY_TP")),
                "recipient_city": _clean_str(r.get("CITY")),
                "recipient_state": _clean_str(r.get("STATE")),
                "transaction_tp": _clean_str(r.get("TRANSACTION_TP")),
                "direction": direction,
                "transaction_amt": amount,
                "contribution_amt": amount if direction == FUNDING_DIRECTION else None,
                "is_self_committee": cmte_id in self_cmtes,
                "transaction_date": parse_fec_date(r.get("TRANSACTION_DT")),
                "source_url": fec_committee_url(cmte_id, cycle) if cmte_id else None,
                "jurisdiction": JURISDICTION,
                "retrieved_at": retrieved_at,
            }
        )
    return pd.DataFrame(out, columns=FEC_CONTRIBUTION_COLS).drop_duplicates(subset=["sub_id"])


def attach_committee_identity(contrib: pd.DataFrame, committee: pd.DataFrame) -> pd.DataFrame:
    """
    Resolve WHO gave the money, by looking `cmte_id` up in the committee master.

    The pas2 row names only the payee, so without this the donor is an opaque id.
    Two fields, because they answer different questions:
      contributor_name          "AMERICAN MEDICAL ASSOCIATION POLITICAL ACTION COMMITTEE"
      contributor_connected_org "AMERICAN MEDICAL ASSOCIATION"  <- the org behind it

    Unconnected PACs legitimately have no sponsoring org, so connected_org stays null
    for them and the committee name is the only available label.
    """
    if contrib.empty or committee.empty:
        return contrib
    names = {
        (c, y): n for c, y, n in zip(committee["cmte_id"], committee["cycle"], committee["cmte_name"])
    }
    orgs = {
        (c, y): o
        for c, y, o in zip(committee["cmte_id"], committee["cycle"], committee["connected_org_name"])
    }
    out = contrib.copy()
    keys = list(zip(out["cmte_id"], out["cycle"]))
    out["contributor_name"] = [names.get(k) for k in keys]
    out["contributor_connected_org"] = [orgs.get(k) for k in keys]
    return out


def sort_curated(name: str, df: pd.DataFrame) -> pd.DataFrame:
    orders = {
        "fec_candidate": ["cycle", "cand_id"],
        "fec_committee": ["cycle", "cmte_id"],
        "fec_candidate_committee": ["cycle", "cand_id", "cmte_id"],
        "fec_contribution": ["cycle", "cand_id", "transaction_date", "sub_id"],
    }
    by = [c for c in orders[name] if c in df.columns]
    if not by or df.empty:
        return df.reset_index(drop=True)
    return df.sort_values(by, kind="stable").reset_index(drop=True)


# =============================
# OUTPUT
# =============================
# Money joined to the member, per cycle and direction. A view, so it can never drift
# from the contribution rows and costs nothing to keep current.
FUNDING_VIEW = """
    CREATE VIEW fed_funding_by_cycle AS
    SELECT p.fed_person_id,
           p.full_name,
           c.cycle,
           c.direction,
           COUNT(*)                AS transactions,
           SUM(c.transaction_amt)  AS total_amt
      FROM fec_contribution c
      JOIN fed_person p ON p.fed_person_id = c.fed_person_id
     GROUP BY 1, 2, 3, 4
"""

# Top donors per member: contributions only, own committees excluded.
# `donor` falls back committee-name -> cmte_id, and NEVER to recipient_name — that
# field is the payee, so using it here would list a member's own campaign as a donor.
TOP_DONOR_VIEW = """
    CREATE VIEW fed_top_donors AS
    SELECT p.fed_person_id,
           p.full_name,
           c.cycle,
           c.cmte_id,
           COALESCE(NULLIF(c.contributor_connected_org, ''),
                    NULLIF(c.contributor_name, ''),
                    c.cmte_id)     AS donor,
           c.contributor_name      AS committee_name,
           SUM(c.contribution_amt) AS total_contributed,
           COUNT(*)                AS transactions,
           MAX(c.source_url)       AS source_url
      FROM fec_contribution c
      JOIN fed_person p ON p.fed_person_id = c.fed_person_id
     WHERE c.direction = 'contribution'
       AND c.is_self_committee = 0
     GROUP BY 1, 2, 3, 4, 5, 6
"""


# Donor money beside the votes it sits alongside, bridged cycle -> Congress via
# fed_term. Deliberately descriptive: it reports that a donor gave $N for the cycle
# that seated a Congress, and how the member voted on bills in a policy area during
# it. It asserts NO link between the two. Per the project's editorial rule, a human
# reads this with the source links before anything is published — there is no
# influence score here and there must not be one.
DONOR_VOTE_VIEW = """
    CREATE VIEW fed_donor_vote_context AS
    SELECT d.fed_person_id,
           d.full_name,
           d.cycle,
           t.congress,
           d.cmte_id,
           d.donor,
           d.total_contributed,
           b.policy_area,
           SUM(CASE WHEN c.position = 'yes' THEN 1 ELSE 0 END) AS votes_yes,
           SUM(CASE WHEN c.position = 'no'  THEN 1 ELSE 0 END) AS votes_no,
           COUNT(*)                                            AS votes_total,
           d.source_url
      FROM fed_top_donors  d
      JOIN fed_term        t ON t.fed_person_id = d.fed_person_id AND t.fec_cycle = d.cycle
      JOIN fed_vote_cast   c ON c.fed_person_id = d.fed_person_id AND c.congress = t.congress
      JOIN fed_vote_event  e ON e.fed_vote_event_id = c.fed_vote_event_id
      JOIN fed_bill        b ON b.fed_bill_id = e.fed_bill_id
     WHERE b.policy_area IS NOT NULL
     GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 12
"""


def load_sqlite(tables: Dict[str, pd.DataFrame]) -> None:
    con = sqlite3.connect(str(DB_PATH))
    try:
        for name, df in tables.items():
            df.to_sql(name, con, if_exists="replace", index=False)
        cur = con.cursor()
        for stmt in (
            "CREATE INDEX IF NOT EXISTS idx_fec_contrib_person ON fec_contribution(fed_person_id, cycle)",
            "CREATE INDEX IF NOT EXISTS idx_fec_contrib_cmte ON fec_contribution(cmte_id, cycle)",
            "CREATE INDEX IF NOT EXISTS idx_fec_contrib_dir ON fec_contribution(direction)",
            "CREATE INDEX IF NOT EXISTS idx_fec_cmte ON fec_committee(cmte_id, cycle)",
            "CREATE INDEX IF NOT EXISTS idx_fec_cand ON fec_candidate(cand_id, cycle)",
        ):
            cur.execute(stmt)

        have = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        cur.execute("DROP VIEW IF EXISTS fed_donor_vote_context")  # depends on the two below
        for view, ddl in (("fed_funding_by_cycle", FUNDING_VIEW), ("fed_top_donors", TOP_DONOR_VIEW)):
            cur.execute(f"DROP VIEW IF EXISTS {view}")
            if {"fec_contribution", "fed_person"} <= have:
                cur.execute(ddl)

        # Needs the vote side too, so it's skipped on a finance-only DB.
        if {"fec_contribution", "fed_person", "fed_term", "fed_vote_cast",
                "fed_vote_event", "fed_bill"} <= have:
            cur.execute(DONOR_VOTE_VIEW)
        con.commit()
    finally:
        con.close()


# =============================
# MAIN
# =============================
def parse_args() -> argparse.Namespace:
    from datetime import date

    current = congress_for_year(date.today().year)
    default_cycles = cycles_for_congresses(range(current - DEFAULT_N_CONGRESSES + 1, current + 1))
    p = argparse.ArgumentParser(description="FEC ingest — committee money to MI's congressional delegation.")
    p.add_argument("--cycles", type=int, nargs="*", default=default_cycles,
                   help=f"Election cycles to ingest (default: {default_cycles[0]}-{default_cycles[-1]}).")
    p.add_argument("--refresh", action="store_true", help="Re-download cached FEC bulk files.")
    p.add_argument("--rebuild", action="store_true", help="Discard stored fec_* rows and rebuild from this run alone.")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    cycles = sorted({cycle_for_year(int(c)) for c in args.cycles})

    ensure_dirs()
    acquire_lock()
    try:
        person_path = CURATED_DIR / "fed_person.parquet"
        if not person_path.exists():
            raise SystemExit(
                "fed_person.parquet not found — the FEC ingest joins money to the federal "
                "person spine. Build it first:\n    python src\\ingest_federal.py"
            )
        fed_person = pd.read_parquet(person_path)
        cand_index = candidate_id_index(fed_person)
        print(f"FEC ingest — cycles {cycles[0]}-{cycles[-1]} ({len(cycles)} cycles)")
        print(f"  tracked members: {len(fed_person)} | FEC candidate ids: {len(cand_index)}")

        dl = Downloader(refresh=args.refresh)
        cand_frames, ccl_frames, cmte_frames, contrib_frames = [], [], [], []

        # ---- Pass 1: candidates + their own committees, across every cycle ----
        # Gathered up front because a member's committee from an earlier run for a
        # different seat can still transfer money in a later cycle. Flagging
        # is_self_committee off one cycle's linkage alone would miss those and report
        # the member's own campaign as an outside donor.
        self_cmtes: Set[str] = set()
        for cycle in cycles:
            try:
                cn_path = fetch_bulk(dl, "cn", cycle)
                ccl_path = fetch_bulk(dl, "ccl", cycle)
            except Exception as e:
                print(f"  [{cycle}] candidate/linkage download failed: {e}")
                continue
            if cn_path:
                cand_frames.append(build_candidate_table(iter_bulk_rows(cn_path, CN_COLS), cycle, cand_index))
            if ccl_path:
                ccl_df, cycle_cmtes = build_candidate_committee_table(
                    iter_bulk_rows(ccl_path, CCL_COLS), cycle, cand_index
                )
                ccl_frames.append(ccl_df)
                self_cmtes |= cycle_cmtes
        print(f"  own committees across all cycles: {len(self_cmtes)}")

        # ---- Pass 2: the money ----
        for cycle in cycles:
            try:
                pas2_path = fetch_bulk(dl, "pas2", cycle)
                cm_path = fetch_bulk(dl, "cm", cycle)
            except Exception as e:
                print(f"  [{cycle}] contribution download failed: {e}")
                continue
            if pas2_path is None:
                print(f"  [{cycle}] no pas2 file — skipped")
                continue

            contrib = build_contribution_table(
                iter_bulk_rows(pas2_path, PAS2_COLS), cycle, cand_index, self_cmtes
            )

            cmte_df = pd.DataFrame(columns=FEC_COMMITTEE_COLS)
            if cm_path and not contrib.empty:
                wanted = set(contrib["cmte_id"].dropna().unique())
                cmte_df = build_committee_table(iter_bulk_rows(cm_path, CM_COLS), cycle, wanted)
            cmte_frames.append(cmte_df)

            contrib = attach_committee_identity(contrib, cmte_df)
            contrib_frames.append(contrib)

            funding = contrib[contrib["direction"] == FUNDING_DIRECTION]["contribution_amt"].sum()
            against = contrib[contrib["direction"] == "independent_against"]["transaction_amt"].sum()
            print(f"  [{cycle}] contributions={len(contrib):,} committees={len(cmte_df):,} "
                  f"| funding=${funding:,.0f} | spent_against=${against:,.0f}")
            time.sleep(SLEEP_SECS)

        def _concat(frames: List[pd.DataFrame], cols: List[str]) -> pd.DataFrame:
            return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=cols)

        tables = {
            "fec_candidate": _concat(cand_frames, FEC_CANDIDATE_COLS),
            "fec_committee": _concat(cmte_frames, FEC_COMMITTEE_COLS),
            "fec_candidate_committee": _concat(ccl_frames, FEC_CANDIDATE_COMMITTEE_COLS),
            "fec_contribution": _concat(contrib_frames, FEC_CONTRIBUTION_COLS),
        }
        fetched = {k: len(v) for k, v in tables.items()}

        if args.rebuild:
            print("\n--rebuild: discarding stored fec_* rows.")
        else:
            print("\nMerging into stored curated tables...")
            tables = {
                name: merge_table(name, df, TABLE_COLS[name], NATURAL_KEYS[name])
                for name, df in tables.items()
            }
        tables = {name: sort_curated(name, df) for name, df in tables.items()}

        # ---- QA ----
        print("\nQA (this run -> stored total):")
        for name, df in tables.items():
            print(f"  {name:<26} {fetched[name]:>8,} -> {len(df):>8,}")

        contrib = tables["fec_contribution"]
        if len(contrib):
            print("\n  by direction (why you must not SUM(transaction_amt) blindly):")
            summary = (
                contrib.groupby("direction")
                .agg(rows=("sub_id", "size"), total=("transaction_amt", "sum"))
                .sort_values("total", ascending=False)
            )
            for d, row in summary.iterrows():
                print(f"    {d:<22} {int(row['rows']):>7,} rows  ${row['total']:>15,.0f}")
            unresolved = int(contrib["fed_person_id"].isna().sum())
            print(f"\n  contributions with unknown fed_person_id: {unresolved}")
            print(f"  from the member's own committee (excluded from donor totals): "
                  f"{int(contrib['is_self_committee'].sum()):,}")
            named = int(contrib["contributor_name"].notna().sum())
            orgs = int(contrib["contributor_connected_org"].notna().sum())
            print(f"  donor committee named: {named:,}/{len(contrib):,} "
                  f"| with a sponsoring org: {orgs:,}")

        for name, df in tables.items():
            write_parquet(df, name)
        print("\nWrote Parquet to", CURATED_DIR)
        load_sqlite(tables)
        print("Loaded SQLite:", DB_PATH)
    finally:
        release_lock()


if __name__ == "__main__":
    main()
