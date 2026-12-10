"""pytest configuration — make the package importable and tests discoverable
whether run from the repo root or the tests/ directory."""

import os
import sys

ROOT = os.path.dirname(os.path.abspath(__file__))
for p in (ROOT, os.path.join(ROOT, "tests")):
    if p not in sys.path:
        sys.path.insert(0, p)
