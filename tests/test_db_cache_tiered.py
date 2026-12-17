import json
import threading

from db_cache_tiered import TieredCache
from db_cache_tiered.cli import main


def test_l1_eviction_falls_back_to_l2():
    cache = TieredCache(l1_max=2)
    cache.set("a", 1)
    cache.set("b", 2)
    cache.set("c", 3)  # evicts a from L1, L2 still has it
    assert cache.get("a") == 1
    assert cache.stats["l2_hits"] >= 1
    cache.delete("a")
    assert cache.get("a") is None


def test_singleflight_loads_once():
    cache = TieredCache()
    calls = []
    barrier = threading.Barrier(4)

    def loader():
        calls.append(1)
        return "loaded"

    def worker(results, idx):
        barrier.wait()
        results[idx] = cache.get_or_load("k", loader)

    results = [None] * 4
    threads = [threading.Thread(target=worker, args=(results, i)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert results == ["loaded"] * 4
    assert len(calls) == 1


def test_cli(capsys):
    assert main(["--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["a"] == 1
