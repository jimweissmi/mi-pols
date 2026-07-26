# mi-pols — Michigan Legislature Transparency

Voting records, funding sources, and (eventually) county-census alignment for Michigan's
state and federal legislators. The goal is **USAFacts-style neutrality with an ESPN-style
profile layout**: assemble the evidence — votes, money, public statements — side by side,
every figure linked to its primary source, and let the reader draw conclusions.

> Design principle: present sourced evidence, don't auto-generate verdicts. No automated
> "lie detector" labels — divergences between statements and votes are surfaced with links
> and reviewed by a human before publishing.

## Layout

```
mi-pols/
├── .venv/            # local virtualenv (git-ignored, regenerate from requirements.txt)
├── data/
│   ├── raw/          # immutable API pulls, git-ignored (re-fetchable)
│   ├── curated/      # Parquet: state person/bill/vote_event/vote_cast +
│   │                 #   federal fed_person/fed_term/fed_bill/fed_vote_* (tracked)
│   └── db/           # local SQLite fallback, git-ignored (see "Where the DB lives")
├── src/              # ingestion / ETL
├── notebooks/        # exploratory analysis
├── tests/            # offline unit tests for the pure transforms
├── requirements.txt
└── .env              # API keys (git-ignored)
```

Architecture: **raw JSON → curated Parquet → SQLite**. Resume-safe, rate-limit-aware,
idempotent. Query the DB with plain SQL from Python (`sqlite3`) or any SQLite tool.

Surrogate keys (`person_id`, `bill_id`, `vote_event_id`, `vote_cast_id`) are
deterministic UUIDv5 values derived from each row's natural key, so they're stable
across rebuilds and safe to use as durable links.

## Setup

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

`.env` holds API keys (not committed):

- `OPENSTATES_API_KEY=...` — OpenStates v3 (person spine + bill catalog).
- `LEGISCAN_API_KEY=...` — LegiScan (canonical roll calls; free key at legiscan.com/legiscan,
  30k queries/month).
- `TRACE_DB_PATH=...` — *optional*, overrides where the SQLite DB is written.

> The federal ingest needs **no key at all**.

### Where the DB lives

`data/curated/*.parquet` is the tracked source of truth. The SQLite DB is **derived**
from it and is deliberately **not** in git — the federal backfill took it past 100 MiB,
which is GitHub's hard per-file limit, and committing a regenerable binary that large
would bloat history permanently.

It resolves in this order:

1. `TRACE_DB_PATH` in `.env` — explicit override.
2. `%OneDrive%/trace/tracethevote.sqlite` — syncs between machines, never touches git.
3. `data/db/tracethevote.sqlite` — local fallback (git-ignored) when OneDrive is absent.

Any ingest writes there directly. To rebuild it from the tracked Parquet — which is all
a fresh clone needs, no API keys, no re-fetching:

```powershell
python src\build_db.py
```

> SQLite and cloud-sync folders don't mix well *during a write*: let an ingest finish
> before OneDrive syncs, and don't run one from two machines at once.

> Never commit notebook outputs — a cell that prints a key will persist it into git.

## Run the state ingest

**Person spine — OpenStates.** Refreshes the people cache and bill-catalog raw JSON. The
LegiScan ingest reads this spine, so populate it first on a fresh clone (`data/raw/` is
git-ignored). It writes no curated tables — LegiScan owns those:

```powershell
python src\ingest_mi_votes.py --refresh-people
```

**Roll calls (canonical) — LegiScan.** Auto-detects the current regular MI session, pulls the
session roster + bills + roll calls, crosswalks legislators onto the OpenStates person spine by
(chamber, district), and updates `person` / `bill` / `vote_event` / `vote_cast`. Resume-safe
(cached raw JSON + `change_hash`), so reruns re-fetch only what changed. Start small, then lift:

```powershell
python src\ingest_legiscan.py --max-bills 15
```

A capped run **merges into** the stored tables rather than replacing them, so
`--max-bills 15` extends coverage instead of truncating the backfill to 15 bills. Pass
`--rebuild` to deliberately discard stored rows and rebuild from that run alone.

## Run the federal ingest

Michigan's **US House + Senate** delegation — roll calls and the bills they were taken
on, for the last 10 Congresses. **No API key required**, and it's independent of the
state pipeline, so this works on a fresh clone with no `.env`:

```powershell
python src\ingest_federal.py                       # Congresses 110-119 (2007-2026)
python src\ingest_federal.py --start-congress 118  # narrower backfill (merges in)
python src\ingest_federal.py --refresh             # re-download cached sources
```

Federal rows live in their own `fed_*` tables rather than in the state
`person` / `bill` / `vote_event` / `vote_cast`, because the LegiScan ingest rewrites
those four wholesale — a federal row there would be destroyed on the next state run.
Query across both jurisdictions through the SQL views `person_all`,
`vote_event_all`, `vote_cast_all`.

| table | grain | natural key |
|---|---|---|
| `fed_person` | one legislator | `bioguide_id` |
| `fed_term` | legislator × Congress served (party/chamber/district as of then, plus `fec_cycle`) | `bioguide_id, congress` |
| `fed_bill` | bill that had ≥1 recorded vote | `congress, bill_number` |
| `fed_vote_event` | one roll call (**whole chamber**, so a member reads against the total) | `congress, chamber, rollnumber` |
| `fed_vote_cast` | one MI member's cast | `congress, chamber, rollnumber, icpsr_id` |

Every roll call in each chamber is stored as an event, but only *Michigan* members'
casts — that's what keeps a 20-year backfill at ~194k rows instead of tens of millions.

## Run the FEC ingest

Committee money to the same delegation, for the ten election cycles that seated
Congresses 110–119. Also **keyless** — FEC bulk data is public domain:

```powershell
python src\ingest_fec.py                # cycles 2006-2024
python src\ingest_fec.py --cycles 2024  # one cycle
```

It reads `fed_person.parquet` and joins on the FEC candidate ids already stored there,
so run `ingest_federal.py` first.

| table | grain | natural key |
|---|---|---|
| `fec_candidate` | tracked member × cycle, as FEC registered them | `cand_id, cycle` |
| `fec_committee` | contributing committee × cycle, incl. its sponsoring org | `cmte_id, cycle` |
| `fec_candidate_committee` | which committees a member controls | `cand_id, cmte_id, cycle` |
| `fec_contribution` | one itemized transaction | `sub_id` (FEC's own id) |

Two SQL views sit on top: `fed_funding_by_cycle` (totals per member/cycle/direction)
and `fed_top_donors` (contributions only, own committees excluded).

### Read `direction` before you sum anything

`fec_contribution` holds three different kinds of money:

| direction | codes | what it is |
|---|---|---|
| `contribution` | 24K, 24Z, 24P, 24U, 24T | money **to** the campaign |
| `independent_for` | 24E, 24F | spent supporting them, not campaign-controlled |
| `independent_against` | **24A, 24N** | spent to **defeat** them |
| `coordinated_party` / `other` | 24C / 24G, 24H, 24I, 24R | party coordination, transfers |

This is not a footnote. Across these ten cycles, `SUM(transaction_amt)` totals
**$449.4M**, but actual contributions are **$144.4M** — and **$207.1M of the rest was
spent trying to defeat these members**. Summing blindly reports opposition money as
funding.

So `contribution_amt` is null unless `direction = 'contribution'`. **Sum
`contribution_amt`**, and the common case is right by construction. Also note:
transactions from a member's own committee are flagged `is_self_committee` and
excluded from `fed_top_donors`; negative rows are real refunds — never `abs()` them.

> **What this is not:** `pas2` is *committee* money. Individual donors are itemized in
> FEC's `indiv` bulk file (~4 GB for 2024 alone) and are **out of scope** here, so these
> tables are not total fundraising. The OpenFEC `schedule_a` API is the route for
> individual donors and needs a free api.data.gov key.

## Tests

Offline — no API key, no network, no writes to `data/`:

```powershell
python -m pytest tests\ -q
```

## Current data

Full 103rd Legislature (2025–2026) session backfilled from LegiScan:

- 152 legislators in the person spine (110 House / 38 Senate / 4 executive).
- 3,883 bills, **2,592 roll-call vote events** (1,537 House / 1,055 Senate),
  **107,210 vote casts** (89,588 yes / 16,773 no / 832 absent / 17 not-voting).
- **Both chambers fully covered**: all 110 House + 38 Senate members appear in vote casts,
  crosswalked onto the OpenStates person spine by (chamber, district) with **zero unresolved
  votes**. The former gap — OpenStates' sparse **MI House** roll-call coverage (Senate-only,
  ~37 members) — is closed. LegiScan is the canonical roll-call source (`src/ingest_legiscan.py`).

**Federal — Congresses 110–119 (2007–2026), MI delegation** (`src/ingest_federal.py`):

- **45 legislators** across **163 legislator-Congress terms**; all 45 carry an FEC
  candidate id, so the Phase 3 money join is fully wired.
- **19,496 roll-call events** (chamber-wide) and **7,832 bills** with a recorded vote.
- **193,650 Michigan vote casts** (119,278 yes / 69,605 no / 4,627 not voting / 140 present),
  180,000 House + 13,650 Senate, with **zero unresolved legislators and zero orphaned casts**.
- Delegation size tracks reapportionment exactly — 15 House seats through the 112th,
  14 from the 113th, 13 from the 118th; the 112th and 115th show one extra member each,
  which is the mid-term replacements (McCotter→Curson, Conyers→Jones).
- Members who switched chamber (Peters, Slotkin) or party (Amash, Mitchell) resolve to a
  **single** `fed_person`, so a profile shows one continuous record.

**Federal campaign finance — cycles 2006–2024** (`src/ingest_fec.py`):

- **104,729 itemized transactions** from **15,481 committees**, with **zero unresolved
  members** and a donor committee named on every row (74,292 also carry a sponsoring org).
- **$144.4M in actual contributions** — against **$207.1M spent to defeat** these members
  and $88.9M spent independently supporting them. A naive `SUM(transaction_amt)` would
  report all $449.4M as "funding".
- `fed_donor_vote_context` joins donor totals to votes by policy area, bridging FEC cycle
  to Congress through `fed_term`.

## Roadmap

1. **Solidify state spine** — *(done)* LegiScan ingest (`src/ingest_legiscan.py`) closed
   the MI House roll-call gap; full session backfilled; ids stable; ingest merges
   incrementally; transforms under test.
2. **Add federal** — *(done)* `unitedstates/congress-legislators` for the person spine
   and id crosswalk, [Voteview](https://voteview.com) for roll calls. Both keyless.
   (ProPublica's Congress API was retired July 2024; do not use it.) *Remaining gap:*
   Voteview carries `bill_number` and the vote question, but no bill **titles** — those
   need the Congress.gov API (free key) behind an opt-in `--enrich-bills` flag.
3. **Funding** — *(federal committee money done)* `src/ingest_fec.py` ingests FEC bulk
   `cn`/`ccl`/`cm`/`pas2` for cycles 2006–2024 and joins on the ids Phase 2 stored.
   *Remaining:*
   - Itemized **individual** contributions — OpenFEC `schedule_a` filtered to each
     member's committees (needs a free api.data.gov key; the `indiv` bulk file is
     ~15 GB across ten cycles, so the API is the right route).
   - OpenSecrets industry tags as an *optional* overlay (educational-use license —
     check the terms before publishing, and never redistribute in bulk).
   - MI SOS / MERTS for state-level money is the hardest source; do it last.
4. **Link donors to votes** — *(done for federal)* the `fed_donor_vote_context` view
   bridges cycle → Congress through `fed_term`, putting a donor's total beside the
   member's votes by policy area. Strictly **co-occurrence with links**, never a causal
   claim, per the editorial constraint. No influence scores, and there must not be any.
5. **HTML profiles** — Jinja2 → static per-legislator pages ("ESPN" layer).
6. **Census + alignment** — Census ACS API + district↔county crosswalk (TIGER/Geocorr).
   Present alignment as transparent, sourced, reproducible metrics — not a black-box score.

## Data sources & attribution

- **Roll calls & bills**: [LegiScan](https://legiscan.com). LegiScan API data is licensed under
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/); this project credits LegiScan as the
  source wherever that data is displayed or published. Data is not redistributed in bulk.
- **Legislator roster & bill catalog**: [OpenStates](https://openstates.org) (v3 API).
- **Federal legislator spine & id crosswalk**:
  [`unitedstates/congress-legislators`](https://github.com/unitedstates/congress-legislators)
  — public domain (CC0).
- **Campaign finance**: [Federal Election Commission](https://www.fec.gov/data/browse-data/?tab=bulk-data)
  bulk data — a US government work and therefore public domain. Figures link back to the
  committee's page on fec.gov.
- **Federal roll calls**: [Voteview](https://voteview.com), Lewis, Jeffrey B., Keith Poole,
  Howard Rosenthal, Adam Boche, Aaron Rudkin, and Luke Sonnet (2025), *Voteview:
  Congressional Roll-Call Votes Database*. Cite Voteview wherever this data is displayed.
  Roll calls link back to the **primary** chamber record — [House
  Clerk](https://clerk.house.gov/Votes) or
  [Senate.gov](https://www.senate.gov/legislative/votes.htm) — not to Voteview.
