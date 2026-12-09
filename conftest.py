"""Pytest bootstrap for the zero-dependency ``src`` layout.

The documented commands set ``PYTHONPATH=src`` (see Makefile / RUNNING.md). This
conftest additionally makes a bare ``pytest`` invocation from the repository root
collect and import the package without any environment configuration.
"""

from __future__ import annotations

import sys
from pathlib import Path

_SRC = Path(__file__).resolve().parent / "src"
if _SRC.is_dir() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))
