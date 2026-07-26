# CLAUDE.md

Michigan Legislature transparency data: voting records, funding, and eventual
county-census alignment. See [README.md](README.md) for project goals and roadmap.

## Commands

```powershell
.\.venv\Scripts\Activate.ps1
python -m pytest tests\ -q             # offline; no API key needed
python src\ingest_legiscan.py --max-bills 15    # merges into stored coverage
python src\ingest_mi_votes.py --refresh-people  # refresh the person spine cache
python src\ingest_federal.py                    # MI US House+Senate, last 10 Congresses
python src\build_db.py                          # rebuild SQLite from curated Parquet
```

## Architecture

`raw JSON -> curated Parquet -> SQLite`. Raw pulls are cached under `data/raw/`
(git-ignored) so reruns are resume-safe; `data/curated/*.parquet` is tracked so the
analysis is reproducible.

**The SQLite DB is derived and is NOT in git.** Parquet is the source of truth;
[src/build_db.py](src/build_db.py) rebuilds the DB from it. The federal backfill took
the DB to ~104 MiB, past GitHub's hard 100 MiB per-file limit, so committing it would
both fail on push and bloat history permanently. `resolve_db_path()` in
[src/ingest_mi_votes.py](src/ingest_mi_votes.py) resolves it: `TRACE_DB_PATH` env var,
then `%OneDrive%/trace/`, then `data/db/` — all three git-ignored. Don't re-add
`data/db/` to the index, and don't hardcode a DB path; import `DB_PATH`.

**Table ownership is split, and it matters:**

- [src/ingest_legiscan.py](src/ingest_legiscan.py) **owns** `person`, `bill`,
  `vote_event`, `vote_cast`. LegiScan is the canonical roll-call source — it covers
  both chambers, where OpenStates has sparse MI *House* coverage.
- [src/ingest_mi_votes.py](src/ingest_mi_votes.py) owns the **person spine**
  (`build_person_table`) and the OpenStates raw cache. It deliberately writes no
  curated tables. It used to, with a different schema, which meant running it
  clobbered the LegiScan backfill. Don't reintroduce a write path there.
- [src/ingest_federal.py](src/ingest_federal.py) **owns** `fed_person`, `fed_term`,
  `fed_bill`, `fed_vote_event`, `fed_vote_cast` — Michigan's US House + Senate
  delegation. It touches no state table.
- [src/ingest_fec.py](src/ingest_fec.py) **owns** `fec_candidate`, `fec_committee`,
  `fec_candidate_committee`, `fec_contribution` — committee money to that delegation.
  It reads `fed_person.parquet` and writes no federal or state table.

LegiScan legislators are crosswalked onto the OpenStates spine by `(chamber, district)`.
`district_number()` normalizes `"HD-005"` and `"5"` to `"5"` so the join lands.

**Federal rows live in a `fed_*` namespace, not in the state tables.** This is not
stylistic: `ingest_legiscan.load_sqlite_replace()` writes `person` / `bill` /
`vote_event` / `vote_cast` with `if_exists="replace"`, so a federal row placed in any
of them is silently destroyed by the next state ingest. Cross-jurisdiction reads go
through the SQL views `person_all` / `vote_event_all` / `vote_cast_all`, which are
rebuilt from whatever both sides currently hold and are skipped if the state tables
are absent. Federal reuses the state `chamber` vocabulary (House=`lower`,
Senate=`upper`) so those views need no per-source CASE.

**The federal crosswalk hub is `unitedstates/congress-legislators`.** Its `id` block
carries `bioguide` (→ House Clerk / Senate.gov / Congress.gov), `icpsr` (→ Voteview
roll calls), `fec` (→ FEC campaign finance) and `opensecrets` (→ CRP industry tags)
on one record. That single file is what makes donor→vote joinable; keep it central.
ICPSR is resolved by *two* paths — congress-legislators' own `icpsr`, then Voteview's
`bioguide_id` — because neither is complete alone. Voteview also mints a **new ICPSR
on a party switch** (Amash, Mitchell), so ICPSR is not a person key; `bioguide_id` is.

**Federal sources are deliberately keyless.** A fresh clone with no `.env` must still
build the federal tables. Don't add a Congress.gov/ProPublica dependency to the core
path — bill *titles* are the one thing Voteview lacks, and enriching them belongs
behind an opt-in flag, not in the default run.

## Conventions that are load-bearing

**Surrogate ids are deterministic.** `stable_id(kind, *parts)` is a UUIDv5 over the
row's natural key. Never mint a `uuid4()` for a curated id: random surrogates renumber
every table on every run, which makes incremental merges impossible and would re-key
per-legislator page URLs on each rebuild. `STABLE_ID_NAMESPACE` must never change.

**Ingest merges; it does not replace.** `upsert()` keys on *external LegiScan ids*
(`NATURAL_KEYS`), never surrogates, so a merge survives an id-scheme change. A run
capped by `--max-bills` extends stored coverage rather than truncating it. Use
`--rebuild` to deliberately discard stored rows.

**Every curated row carries its own natural key.** `vote_cast` holds
`external_legiscan_rollcall_id` so a cast is identified by (roll call, legislator)
without trusting a surrogate. New tables should follow this.

**Fail loudly on a missing spine.** An empty OpenStates spine raises `EmptySpineError`
rather than quietly producing a person table with no OpenStates ids, no `source_url`,
and no given/family names. `data/raw/` is git-ignored, so a fresh clone has no spine.

## Money: never SUM(transaction_amt)

`fec_contribution` holds three different kinds of money, distinguished by `direction`:

| direction | codes | what it is |
|---|---|---|
| `contribution` | 24K, 24Z, 24P, 24U, 24T | money **to** the campaign |
| `independent_for` | 24E, 24F | spent supporting them, not campaign-controlled |
| `independent_against` | **24A, 24N** | spent to **defeat** them |
| `coordinated_party` / `other` | 24C / 24G, 24H, 24I, 24R | party coordination, transfers |

`SUM(transaction_amt)` across a member's rows reports money spent to beat them as
money backing them. That's why `contribution_amt` exists — it is null unless
`direction = 'contribution'`, so the ordinary "what did this donor give" query is
right by construction. Sum `contribution_amt`, or filter on `direction`, always.
Unknown transaction codes classify as `other`, never into the funding bucket.

Two more traps: contributions from a member's **own** committee are flagged
`is_self_committee` and excluded from the `fed_top_donors` view (a campaign
transferring its own money is not a donor); and **negative amounts are real** refunds
and redesignations, so never `abs()` them.

`pas2` is **committee** money only. Individual donors are in the `indiv` bulk file
(~4 GB for 2024 alone, ~15 GB over ten cycles) and are deliberately out of scope —
the OpenFEC `schedule_a` route needs an api.data.gov key. Don't imply the tables show
total fundraising; they show organizational money.

## Editorial constraint

From the README, and it governs what code may do: present sourced evidence, don't
auto-generate verdicts. No automated "lie detector" labels. Divergences between
statements and votes get surfaced with links for human review before publishing.
Every displayed figure links to its primary source. LegiScan data is CC BY 4.0 and
must be credited wherever displayed; don't redistribute it in bulk.

## Gotchas

- Secrets live in `.env` (git-ignored). **Never commit notebook outputs** — an API key
  was previously committed via a cell that printed it. Clear outputs before committing.
- `data/run.lock` blocks overlapping ingest runs; delete it manually if a run died.
- Tests import `src/` modules by bare name via [tests/conftest.py](tests/conftest.py),
  matching how the scripts import each other at runtime.
- [src/migrate_stable_ids.py](src/migrate_stable_ids.py) is a completed one-time
  migration, kept for provenance. It is idempotent; it should not need running again.
