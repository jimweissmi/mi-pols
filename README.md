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
│   ├── curated/      # Parquet: person, bill, vote_event, vote_cast (tracked)
│   └── db/           # tracethevote.sqlite (SQLite, query layer)
├── src/              # ingestion / ETL
├── notebooks/        # exploratory analysis
├── requirements.txt
└── .env              # API keys (git-ignored)
```

Architecture: **raw JSON → curated Parquet → SQLite**. Resume-safe, rate-limit-aware,
idempotent. Query the DB with plain SQL from Python (`sqlite3`) or any SQLite tool.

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

## Run the state ingest

**Roll calls (canonical) — LegiScan.** Auto-detects the current regular MI session, pulls the
session roster + bills + roll calls, crosswalks legislators onto the OpenStates person spine by
(chamber, district), and rebuilds `person` / `bill` / `vote_event` / `vote_cast`. Resume-safe
(cached raw JSON + `change_hash`), so reruns re-fetch only what changed. Start small, then lift:

```powershell
python src\ingest_legiscan.py --max-bills 15
```

**OpenStates ingest** — refreshes the people cache and bill catalog raw JSON. LegiScan supersedes
it as the roll-call source, so this no longer owns the canonical vote tables:

```powershell
python src\ingest_mi_votes.py --max-bills 40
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

## Roadmap

1. **Solidify state spine** — *(in progress)* LegiScan ingest added
   (`src/ingest_legiscan.py`) to close the MI House roll-call gap; lift bill caps.
2. **Add federal** — `unitedstates/congress-legislators` + Congress.gov API (ProPublica's
   Congress API was retired July 2024; do not use it).
3. **Funding** — FEC API (federal), OpenSecrets bulk data for industry tags (educational-use
   license — check before publishing), MI SOS / MERTS bulk for state (hardest; do last).
4. **HTML profiles** — Jinja2 → static per-legislator pages ("ESPN" layer).
5. **Census + alignment** — Census ACS API + district↔county crosswalk (TIGER/Geocorr).
   Present alignment as transparent, sourced, reproducible metrics — not a black-box score.

## Data sources & attribution

- **Roll calls & bills**: [LegiScan](https://legiscan.com). LegiScan API data is licensed under
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/); this project credits LegiScan as the
  source wherever that data is displayed or published. Data is not redistributed in bulk.
- **Legislator roster & bill catalog**: [OpenStates](https://openstates.org) (v3 API).
