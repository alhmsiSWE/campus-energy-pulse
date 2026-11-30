"""Regenerate both datasets from the fixed seed.

    python scripts/generate_data.py            # writes data/sample and data/demo
    python scripts/generate_data.py --seed 7   # a different demo (the test set never changes)
"""
import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from cep.generator import DEMO_SEED, write_demo, write_sample  # noqa: E402

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--seed", type=int, default=DEMO_SEED)
args = parser.parse_args()
print("test set:", write_sample(ROOT / "data" / "sample"))
print("demo    :", write_demo(ROOT / "data" / "demo", seed=args.seed))
