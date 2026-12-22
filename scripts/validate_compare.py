"""Check `sounding compare` on real BigQuery against the synthetic shop's answer key.

  uv run scripts/validate_compare.py

Runs four cases at a time in the job project. The queries carry their rows inline and read no
table, so BigQuery should bill 0 bytes; each run is still capped at the 10 MB minimum.
"""

import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "examples" / "synthetic_shop"))
import shop  # noqa: E402  # ty: ignore[import-not-found]

from sounding import bq, compare  # noqa: E402


def check(item):
    name, case = item
    result = bq.compare_queries(shop.inline(DATA, case.old), shop.inline(DATA, case.new), [case.key],
                                max_bytes_billed=compare.MIN_BYTES, allow_billed=True)
    return name, shop.problems(case, result), result


DATA = shop.build()
with ThreadPoolExecutor(4) as pool:
    outcomes = list(pool.map(check, shop.cases(DATA).items()))
for name, wrong, result in outcomes:
    print(f"{'FAIL' if wrong else 'ok':<5}{name:<16} billed {result['receipt']['billed_bytes']} bytes", *wrong, sep="\n     " if wrong else " ")
sys.exit(any(wrong for _, wrong, _ in outcomes))
