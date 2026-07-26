"""
Put src/ on sys.path.

The ingest modules import each other by bare module name (ingest_legiscan does
`from ingest_mi_votes import ...`), which resolves when run as a script because
sys.path[0] is then src/. Tests need the same thing set up explicitly.
"""
from __future__ import annotations

import sys
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))
