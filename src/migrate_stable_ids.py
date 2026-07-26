r"""
One-time migration: random uuid4 surrogates -> deterministic (UUIDv5) surrogates.

Earlier runs of the ingest minted a fresh uuid4() for every person_id / bill_id /
vote_event_id / vote_cast_id on every run. That made the curated tables impossible to
merge incrementally (nothing could be matched against what was already stored) and would
have re-keyed every legislator page URL on each rebuild.

The ingest now derives each surrogate from the row's natural key via `stable_id`, and
`vote_cast` carries `external_legiscan_rollcall_id` so a cast is keyed by
(roll call, legislator) without trusting a surrogate. This script rewrites the already-
committed curated tables into that scheme, in place, without re-fetching from the API:

  1. backfill vote_cast.external_legiscan_rollcall_id by joining through the OLD
     vote_event_id (the only place that link is currently recorded);
  2. re-derive person_id / bill_id / vote_event_id / vote_cast_id from natural keys;
  3. re-point vote_cast.person_id and .vote_event_id at the new person/event ids;
  4. rewrite Parquet + SQLite, and verify row counts and join integrity are unchanged.

Idempotent — running it twice is a no-op. Safe to delete once no old Parquet remains
in circulation.

    python src\migrate_stable_ids.py [--dry-run]
"""
from __future__ import annotations

import argparse
import shutil
import sqlite3
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))

from ingest_mi_votes import CURATED_DIR, DB_PATH, stable_id  # noqa: E402
from ingest_legiscan import (  # noqa: E402
    BILL_COLS,
    PERSON_CROSSWALK_COLS,
    VOTE_CAST_COLS,
    VOTE_EVENT_COLS,
    load_sqlite_replace,
    sort_curated,
)


def _read(name: str) -> pd.DataFrame:
    path = CURATED_DIR / f"{name}.parquet"
    if not path.exists():
        raise SystemExit(f"Missing {path} — nothing to migrate.")
    return pd.read_parquet(path)


def _person_key(os_id, ls_id):
    """Mirror the ingest: OpenStates id owns the key; LegiScan-only people fall back."""
    if pd.notna(os_id) and str(os_id).strip():
        return stable_id("person", "openstates", os_id)
    if pd.notna(ls_id) and str(ls_id).strip():
        return stable_id("person", "legiscan", ls_id)
    return None


def main() -> None:
    ap = argparse.ArgumentParser(description="Migrate curated tables to deterministic ids.")
    ap.add_argument("--dry-run", action="store_true", help="Report what would change; write nothing.")
    args = ap.parse_args()

    person = _read("person")
    bill = _read("bill")
    vote_event = _read("vote_event")
    vote_cast = _read("vote_cast")

    before = (len(person), len(bill), len(vote_event), len(vote_cast))
    print(f"Loaded: person={before[0]} bill={before[1]} vote_event={before[2]} vote_cast={before[3]}")

    # --- 1. backfill the cast -> roll call link before any id is rewritten ---
    if "external_legiscan_rollcall_id" not in vote_cast.columns:
        rc_by_event = dict(
            zip(vote_event["vote_event_id"], vote_event["external_legiscan_rollcall_id"])
        )
        vote_cast["external_legiscan_rollcall_id"] = vote_cast["vote_event_id"].map(rc_by_event)
        unmapped = int(vote_cast["external_legiscan_rollcall_id"].isna().sum())
        print(f"Backfilled external_legiscan_rollcall_id on vote_cast (unmapped: {unmapped})")
        if unmapped:
            raise SystemExit(
                f"{unmapped} casts could not be linked to a roll call. Aborting rather than "
                "writing rows that can never be merged."
            )
    else:
        print("vote_cast already carries external_legiscan_rollcall_id — skipping backfill.")

    # --- 2. re-derive surrogates from natural keys ---
    old_to_new_person = {}
    new_person_ids = []
    for old_id, os_id, ls_id in zip(
        person["person_id"],
        person["external_openstates_person_id"],
        person["external_legiscan_person_id"],
    ):
        new_id = _person_key(os_id, ls_id) or old_id
        old_to_new_person[old_id] = new_id
        new_person_ids.append(new_id)
    person["person_id"] = new_person_ids

    bill["bill_id"] = [stable_id("bill", "legiscan", b) for b in bill["external_legiscan_bill_id"]]
    vote_event["vote_event_id"] = [
        stable_id("vote_event", "legiscan", r) for r in vote_event["external_legiscan_rollcall_id"]
    ]

    # --- 3. re-point the casts ---
    vote_cast["vote_event_id"] = [
        stable_id("vote_event", "legiscan", r) for r in vote_cast["external_legiscan_rollcall_id"]
    ]
    vote_cast["vote_cast_id"] = [
        stable_id("vote_cast", "legiscan", r, p)
        for r, p in zip(
            vote_cast["external_legiscan_rollcall_id"], vote_cast["external_legiscan_person_id"]
        )
    ]
    vote_cast["person_id"] = [old_to_new_person.get(p, p) for p in vote_cast["person_id"]]

    # --- conform to the current schemas, then sort ---
    person = person.reindex(columns=PERSON_CROSSWALK_COLS)
    bill = bill.reindex(columns=BILL_COLS)
    vote_event = vote_event.reindex(columns=VOTE_EVENT_COLS)
    vote_cast = vote_cast.reindex(columns=VOTE_CAST_COLS)
    bill, vote_event, vote_cast = sort_curated(bill, vote_event, vote_cast)

    # --- 4. verify nothing was lost or broken ---
    after = (len(person), len(bill), len(vote_event), len(vote_cast))
    problems = []
    if after != before:
        problems.append(f"row counts changed: {before} -> {after}")
    for name, df, col in (
        ("person", person, "person_id"),
        ("bill", bill, "bill_id"),
        ("vote_event", vote_event, "vote_event_id"),
        ("vote_cast", vote_cast, "vote_cast_id"),
    ):
        if df[col].isna().any():
            problems.append(f"{name}.{col} has nulls")
        if df[col].duplicated().any():
            problems.append(f"{name}.{col} is not unique ({int(df[col].duplicated().sum())} dupes)")
    orphan_casts = int((~vote_cast["vote_event_id"].isin(vote_event["vote_event_id"])).sum())
    if orphan_casts:
        problems.append(f"{orphan_casts} casts orphaned from vote_event")
    unknown_person = int((~vote_cast["person_id"].isin(person["person_id"])).sum())
    if unknown_person:
        problems.append(f"{unknown_person} casts point at an unknown person")

    if problems:
        for p in problems:
            print("  FAIL:", p)
        raise SystemExit("Migration aborted — nothing written.")
    print("Verified: row counts preserved, ids unique, joins intact.")

    if args.dry_run:
        print("--dry-run: no files written.")
        return

    backup = CURATED_DIR.parent / "curated_pre_stable_ids"
    if not backup.exists():
        shutil.copytree(CURATED_DIR, backup)
        print("Backed up previous Parquet to", backup)

    for name, df in (("person", person), ("bill", bill), ("vote_event", vote_event), ("vote_cast", vote_cast)):
        df.to_parquet(CURATED_DIR / f"{name}.parquet", index=False)
    print("Rewrote Parquet in", CURATED_DIR)

    load_sqlite_replace(person, bill, vote_event, vote_cast)
    with sqlite3.connect(str(DB_PATH)) as con:
        con.execute("VACUUM;")
    print("Rewrote SQLite:", DB_PATH)


if __name__ == "__main__":
    main()
