"""CLI for db-cache-tiered."""

from __future__ import annotations

import argparse
import json

from . import __version__
from .core import TieredCache


def build_parser():
    p = argparse.ArgumentParser(prog="db-cache-tiered", description="Two-tier cache demo.")
    p.add_argument("--db", default=":memory:")
    p.add_argument("--json", action="store_true")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    cache = TieredCache(args.db, l1_max=2)
    cache.set("a", 1)
    cache.set("b", 2)
    cache.set("c", 3)
    result = {"a": cache.get("a"), "snapshot": cache.snapshot()}
    print(json.dumps(result, indent=2) if args.json else result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
