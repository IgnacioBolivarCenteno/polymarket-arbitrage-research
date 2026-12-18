"""The CLOB record cache follows the universe: records of markets that left are
dropped from memory, read back from the store when they return (not fetched again), and a
fetched record is kept without the raw CLOB answer."""

from __future__ import annotations

import pytest
import test_observe_runtime as base
from test_observe_runtime import no_trading  # noqa: F401 - the fixture

from apab.models import RelationshipStatus
from apab.observe.runtime import PersistentMarketInfoCache, market_info_to_dict


def _saved(t):
    return {c: (t - 1000 - i, market_info_to_dict(base.clob_record(c)), None) for i, c in enumerate(base.MARKETS)}


@pytest.mark.usefixtures("no_trading")
def test_records_of_markets_that_left_are_dropped_and_read_back_when_they_return(tmp_path):
    t = base.now_ms()
    saved = {**_saved(t), "0xgone": (t - 5, market_info_to_dict(base.clob_record("0xa1")), None)}
    box = base.build(tmp_path, saved=saved)
    rt = box.rt
    rt._open_session()
    assert rt.market_info.record("0xgone") is not None  # the start reads every saved record
    rt.load_relationships()
    assert rt.market_info.record("0xgone") is None  # not in the universe: dropped from memory
    assert rt.market_info.record("0xc1") == (saved["0xc1"][0], base.clob_record("0xc1"))
    box.db.set_relationship_status("x-ai", RelationshipStatus.REJECTED)
    rt.load_relationships()
    assert "x-ai" not in rt.evaluators and rt.market_info.record("0xc1") is None
    box.db.set_relationship_status("x-ai", RelationshipStatus.ACTIVE)
    rt.load_relationships()
    assert "x-ai" in rt.evaluators
    # back from the store, as it was saved, and applied to the observation at once (not "unchecked")
    assert rt.market_info.record("0xc1") == (saved["0xc1"][0], base.clob_record("0xc1"))
    assert rt.market_checks["0xc1"] == saved["0xc1"][0] and rt.market_checks["0xc2"] == saved["0xc2"][0]
    assert box.clob.info_calls == []
    assert set(rt.market_info.records()) == set(rt.universe.markets)  # bounded by the universe


async def test_a_fetched_record_is_kept_without_the_raw_answer():
    rec = base.clob_record("0xa1")
    rec.raw.update({"question": "q" * 1000, "rewards": {"rates": list(range(100))}})

    class Clob:
        async def get_market_info(self, cid):
            return rec

    saves = []
    cache = PersistentMarketInfoCache(Clob(), wall_ms=lambda: 1000, ttl_s=3600, retry_s=60,
                                      save=lambda *a: saves.append(a))
    got = await cache.get_market_info("0xa1")
    assert got is rec  # the caller gets the answer as it came
    held = cache.record("0xa1")[1]
    assert held.raw == {} and held.tokens == rec.tokens and held.fee_rate == rec.fee_rate
    assert saves[0][2] == market_info_to_dict(rec)


def test_a_read_back_record_never_replaces_a_newer_one():
    cache = PersistentMarketInfoCache(None, wall_ms=lambda: 0, ttl_s=3600, retry_s=60)
    cache.load({"0xa1": (100, market_info_to_dict(base.clob_record("0xa1")), None)})
    assert cache.loaded == 1
    cache.load({"0xa1": (50, market_info_to_dict(base.clob_record("0xa1", wrong=True)), None),
                "0xa2": (70, None, "boom")}, startup=False)
    assert cache.record("0xa1")[0] == 100 and cache.loaded == 1
    assert cache.retain(["0xa1"]) == 1 and len(cache) == 1  # the error of 0xa2 dropped too
