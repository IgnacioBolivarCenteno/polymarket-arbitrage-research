"""Observe mode: record every arbitrage opportunity of the relationship database, never trading.

* :mod:`apab.observe.runtime` - :class:`ObserveRuntime`, the ``apab observe`` runtime (built on the
  trading-free :mod:`apab.runtime.core`; not imported here, it loads the feed and the solver);
* :mod:`apab.observe.store` - ``observe.db`` (:class:`ObservationStore`, buffered writes);
* :mod:`apab.observe.recorder` - :class:`Observer`: windows, samples, ladders, gate flags;
* :mod:`apab.observe.quickfilter` - the negRisk top-of-book filter that skips the solver;
* :mod:`apab.observe.traits` - market traits recorded when a window opens;
* :mod:`apab.observe.hooks` - extension points (virtual positions, landscape);
* :mod:`apab.observe.virtual` - :class:`VirtualPositions`: simulated baskets held to resolution;
* :mod:`apab.observe.landscape` - :class:`Landscape`: hourly gap statistics of every relationship.

Nothing in this package places, signs or sends an order, reads credentials or touches the
kill switch or the execution journal.
"""

from apab.observe.hooks import LandscapeHook, VPHook
from apab.observe.landscape import Landscape
from apab.observe.quickfilter import PartitionShape, QuickFilter, partition_shape, quick_filter
from apab.observe.recorder import FreshBooks, Observer, relaxed_settings
from apab.observe.store import ObservationStore
from apab.observe.virtual import VirtualPositions, sell_proceeds

__all__ = [
    "FreshBooks",
    "Landscape",
    "LandscapeHook",
    "ObservationStore",
    "Observer",
    "PartitionShape",
    "QuickFilter",
    "VPHook",
    "VirtualPositions",
    "partition_shape",
    "quick_filter",
    "relaxed_settings",
    "sell_proceeds",
]
