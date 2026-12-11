"""Run every source: python -m ingest.run --data-dir data [--backfill-days 30]"""
from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import requests

from . import octopus, weather


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data-dir", type=Path, default=Path("data"))
    p.add_argument("--backfill-days", type=int, default=30, help="How far back to go when a source has no data yet")
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    failures = 0
    for name, source in (("weather", weather), ("electricity", octopus)):
        try:
            source.run(args.data_dir, backfill_days=args.backfill_days)
        except Exception as exc:  # keep going so one broken source doesn't block the others
            failures += 1
            # Log the type and HTTP status only: exception messages can contain request URLs
            status = exc.response.status_code if isinstance(exc, requests.HTTPError) and exc.response is not None else ""
            logging.error("%s: failed: %s %s", name, type(exc).__name__, status)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
