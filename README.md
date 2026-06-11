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

`.env` holds `OPENSTATES_API_KEY=...` (already present locally; not committed).

## Run the state ingest

```powershell
python src\ingest_mi_votes.py --max-bills 40
```

## Current data (as of migration)

- 149 legislators (110 House / 37 Senate / 2 executive)
- 40 bills, 39 vote events, 1,265 vote casts
- Known gap: vote casts cover only ~37 distinct members (state Senate). OpenStates has
  sparse **MI House** roll-call coverage — Phase 1 fixes this via LegiScan.

## Roadmap

1. **Solidify state spine** — add LegiScan to close the MI House roll-call gap; lift bill caps.
2. **Add federal** — `unitedstates/congress-legislators` + Congress.gov API (ProPublica's
   Congress API was retired July 2024; do not use it).
3. **Funding** — FEC API (federal), OpenSecrets bulk data for industry tags (educational-use
   license — check before publishing), MI SOS / MERTS bulk for state (hardest; do last).
4. **HTML profiles** — Jinja2 → static per-legislator pages ("ESPN" layer).
5. **Census + alignment** — Census ACS API + district↔county crosswalk (TIGER/Geocorr).
   Present alignment as transparent, sourced, reproducible metrics — not a black-box score.
