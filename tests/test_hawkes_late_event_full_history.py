"""A late event arriving when a domain's history is full must not raise.

Found 29 Nov 2026 in the correlation log: 4,401 "IndexError: deque already at its maximum size" in 38 hours. deque.insert
refuses a full bounded deque, so the popleft that followed never ran, and correlation of that event stopped there.
"""
from __future__ import annotations

from shared.utils.streaming_detectors import HawkesIntensityTracker


def _full(size: int = 5) -> HawkesIntensityTracker:
    tracker = HawkesIntensityTracker(max_history=size)
    for t in range(100, 100 + 10 * size, 10):          # 100, 110, ... : full, in order
        tracker.record_event("news", float(t))
    assert len(tracker._history["news"]) == size
    return tracker


def test_a_late_event_into_a_full_history_replaces_the_oldest_and_stays_in_order():
    tracker = _full()
    state = tracker.record_event("news", 125.0)
    assert list(tracker._history["news"]) == [110.0, 120.0, 125.0, 130.0, 140.0]
    assert state["intensity"] >= state["baseline"] > 0


def test_an_event_older_than_a_full_history_leaves_it_unchanged():
    tracker = _full()
    state = tracker.record_event("news", 50.0)
    assert list(tracker._history["news"]) == [100.0, 110.0, 120.0, 130.0, 140.0]
    assert state["baseline"] > 0


def test_a_late_event_does_not_move_the_baseline_window():
    tracker = _full()
    before = (dict(tracker._last_seen), dict(tracker._window_count), dict(tracker._observed_rate))
    tracker.record_event("news", 125.0)
    assert (tracker._last_seen, tracker._window_count, tracker._observed_rate) == before


def test_a_late_event_into_a_history_with_room_is_kept():
    tracker = HawkesIntensityTracker(max_history=5)
    for t in (100.0, 120.0, 110.0):
        tracker.record_event("news", t)
    assert list(tracker._history["news"]) == [100.0, 110.0, 120.0]


def test_repeated_late_events_never_grow_the_history():
    tracker = _full()
    for t in (135.0, 105.0, 139.0, 1.0, 136.0):
        tracker.record_event("news", t)
    history = list(tracker._history["news"])
    assert len(history) == 5 and history == sorted(history)
