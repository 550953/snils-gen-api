#!/usr/bin/env python3
"""Print seed_fp for the given SEED_SECRET (or from env)."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from app.permutation import compute_seed_fp

secret = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("SEED_SECRET", "")
if not secret:
    print("Usage: python scripts/seed_fp.py <SEED_SECRET>", file=sys.stderr)
    print("   or: SEED_SECRET=... python scripts/seed_fp.py", file=sys.stderr)
    sys.exit(1)
print(compute_seed_fp(secret))
