# db-cache-tiered

Two-tier cache (bounded in-memory L1 + SQLite L2) with singleflight stampede protection and hit statistics. Built with Python for storage engines, SQLite internals, and caching, it is designed to run locally and be exercised entirely offline in tests.

## Problem

Hot keys belong in RAM, the long tail on disk, and cache misses must not stampede the loader. This tiered cache promotes L2 hits into L1 and coalesces concurrent loads.

## Quickstart

1. Install:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

2. Demo tiers:

```bash
db-cache-tiered --json
```

3. Singleflight load:

```bash
python3 -c "from db_cache_tiered import TieredCache; c=TieredCache(); print(c.get_or_load('k', lambda: 42))"
```

## Architecture

L1 is an OrderedDict LRU capped at `l1_max`; L2 persists JSON values in SQLite. Misses register a per-key flight: followers wait on an event while the leader loads once and shares the result (or error).

## Usage

```python
from db_cache_tiered import TieredCache

cache = TieredCache("cache.db", l1_max=128)
value = cache.get_or_load("user:1", fetch_user)
```

CLI flags: `--db PATH` and `--json`.

## License

Apache-2.0. See [LICENSE](LICENSE).
