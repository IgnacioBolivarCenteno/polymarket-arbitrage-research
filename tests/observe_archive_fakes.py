"""Offline fakes for the archive-with-worker-processes tests (tests/test_observe_archive_workers.py):
the worker fakes of ``observe_worker_fakes`` with a feed that copies its frames to the archive
(``set_tee``) as the market feed does. Every ``ws`` frame names one token and carries the
process id and a sequence number of that process, so a test can tell that each frame was
archived exactly once and where frames are missing."""

from __future__ import annotations

import asyncio
import json
import os

import observe_worker_fakes as base

from apab.config import Settings
from apab.storage.db import Database

FRAME_EVERY_S = 0.05


class TeeFeed(base.FakeFeed):
    def __init__(self, store, on_event):
        super().__init__(store, on_event)
        self._tee = None
        self.seq = 0

    def set_tee(self, tee) -> None:
        self._tee = tee

    async def set_assets(self, tokens) -> None:
        old = set(self.assets)
        await super().set_assets(tokens)
        tee = self._tee
        if tee is not None and self.running:
            added = [t for t in tokens if t not in old]
            removed = sorted(old - set(tokens))
            if added:
                tee("sub", 0, {"assets": added})
            if removed:
                tee("unsub", 0, {"assets": removed})

    async def run(self) -> None:
        self.running = True
        self._put_all()
        if self._tee is not None:
            self._tee("open", 0, {"assets": list(self.assets)})
        pid = os.getpid()
        while True:
            self.store.mark_feed_alive(self.assets)
            tee = self._tee
            if tee is not None:
                for tok in self.assets:
                    self.seq += 1
                    tee("ws", 0, json.dumps({"event_type": "price_change", "asset_id": tok, "pid": pid,
                                             "seq": self.seq}, separators=(",", ":")))
            await asyncio.sleep(FRAME_EVERY_S)


def parts(settings: Settings, index: int) -> dict:
    return {"db": Database(settings.general.db_path), "gamma": base.FakeGamma(), "clob": base.FakeClob(),
            "feed_factory": TeeFeed, "runtime_kwargs": base.WORKER_KWARGS}
