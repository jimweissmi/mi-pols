r"""
Rebuild the SQLite query layer from the tracked curated Parquet.

The DB is a *derived* artifact and is deliberately not in git — the federal backfill
took it past 100 MiB, GitHub's hard per-file limit. `data/curated/*.parquet` is the
tracked source of truth; this script turns it back into a queryable DB.

By default it writes wherever `resolve_db_path()` points — %OneDrive%/trace/ when
OneDrive is present (so the DB follows you between machines without touching git),
otherwise data/db/. Override with TRACE_DB_PATH in .env.

    python src\build_db.py
    python src\build_db.py --db-path D:\somewhere\else.sqlite
"""
from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path
from typing import Dict, List

import pandas as pd

from ingest_mi_votes import CURATED_DIR, DB_PATH, resolve_db_path

# Tables rebuilt from Parquet, in dependency order. Missing files are skipped: a clone
# that has only run the federal ingest still gets a working federal DB.
STATE_TABLES = ["person", "bill", "vote_event", "vote_cast"]
FEDERAL_TABLES = ["fed_person", "fed_term", "fed_bill", "fed_vote_event", "fed_vote_cast"]

INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_vote_cast_event ON vote_cast(vote_event_id)",
    "CREATE INDEX IF NOT EXISTS idx_vote_cast_person ON vote_cast(person_id)",
    "CREATE INDEX IF NOT EXISTS idx_vote_event_bill ON vote_event(external_legiscan_bill_id)",
    "CREATE INDEX IF NOT EXISTS idx_person_legiscan ON person(external_legiscan_person_id)",
    "CREATE INDEX IF NOT EXISTS idx_vote_cast_rollcall ON vote_cast(external_legiscan_rollcall_id)",
    "CREATE INDEX IF NOT EXISTS idx_fed_cast_event ON fed_vote_cast(fed_vote_event_id)",
    "CREATE INDEX IF NOT EXISTS idx_fed_cast_person ON fed_vote_cast(fed_person_id)",
    "CREATE INDEX IF NOT EXISTS idx_fed_cast_congress ON fed_vote_cast(congress, chamber, rollnumber)",
    "CREATE INDEX IF NOT EXISTS idx_fed_event_bill ON fed_vote_event(fed_bill_id)",
    "CREATE INDEX IF NOT EXISTS idx_fed_term_person ON fed_term(fed_person_id, congress)",
    "CREATE INDEX IF NOT EXISTS idx_fed_term_cycle ON fed_term(fec_cycle)",
    "CREATE INDEX IF NOT EXISTS idx_fed_person_bioguide ON fed_person(bioguide_id)",
]


def load_tables(names: List[str]) -> Dict[str, pd.DataFrame]:
    out: Dict[str, pd.DataFrame] = {}
    for name in names:
        path = CURATED_DIR / f"{name}.parquet"
        if path.exists():
            out[name] = pd.read_parquet(path)
    return out


def build(db_path: Path) -> Dict[str, int]:
    tables = load_tables(STATE_TABLES + FEDERAL_TABLES)
    if not tables:
        raise SystemExit(
            f"No curated Parquet found in {CURATED_DIR}. Run an ingest first:\n"
            "    python src\\ingest_federal.py"
        )

    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(db_path))
    try:
        for name, df in tables.items():
            df.to_sql(name, con, if_exists="replace", index=False)

        cur = con.cursor()
        have = set(tables)
        for stmt in INDEXES:
            # "... ON <table>(" -> table name; skip indexes for tables we didn't load.
            table = stmt.split(" ON ", 1)[1].split("(", 1)[0].strip()
            if table in have:
                cur.execute(stmt)

        # Union views only make sense when both jurisdictions are present.
        from ingest_federal import UNION_VIEWS

        for view, ddl in UNION_VIEWS.items():
            cur.execute(f"DROP VIEW IF EXISTS {view}")
        if set(STATE_TABLES) <= have and set(FEDERAL_TABLES) <= have:
            for ddl in UNION_VIEWS.values():
                cur.execute(ddl)
        con.commit()
    finally:
        con.close()
    return {name: len(df) for name, df in tables.items()}


def main() -> None:
    p = argparse.ArgumentParser(description="Rebuild SQLite from curated Parquet.")
    p.add_argument("--db-path", type=str, default=None, help="Destination DB (default: TRACE_DB_PATH, else %%OneDrive%%/trace, else data/db).")
    args = p.parse_args()

    db_path = Path(args.db_path).expanduser() if args.db_path else resolve_db_path()
    counts = build(db_path)

    print(f"Rebuilt {db_path}")
    for name, n in counts.items():
        print(f"  {name:<16} {n:>9,}")
    size = db_path.stat().st_size
    print(f"\n  {size / 1048576:.1f} MiB")


if __name__ == "__main__":
    main()


# Keep the module-level default importable for callers that just want the path.
__all__ = ["build", "load_tables", "DB_PATH"]
