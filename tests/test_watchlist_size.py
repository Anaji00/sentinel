"""The watchlist is not one feed's slot count (28 Nov 2026). Finnhub's 50 free symbols once capped the whole list at 46-51."""
import importlib.util
import pathlib
import re
import sys

from shared.utils import live_focus as lf
from shared.utils import watchlists as wl

ROOT = pathlib.Path(__file__).resolve().parents[1]
TRADFI = ROOT / "services" / "collector-tradfi"
sys.path.insert(0, str(TRADFI))
_spec = importlib.util.spec_from_file_location("tradfi_main_wl", TRADFI / "main.py")
tradfi = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(tradfi)


def test_the_list_holds_more_than_any_one_stream_and_the_trim_matches():
    assert wl.WATCHLIST_MAX > lf.FINNHUB_TICK_SLOTS + lf.ALPACA_TICK_SLOTS
    assert wl.WATCHLIST_TRIM_STOP == -(wl.WATCHLIST_MAX + 1) and 50 <= wl.WATCHLIST_PRUNE_AT < wl.WATCHLIST_MAX


def test_no_writer_trims_the_watched_equities_to_a_number_of_its_own():
    found = []
    for path in (ROOT / "services").rglob("*.py"):
        for stop in re.findall(r"zremrangebyrank\((?:WATCHED_EQUITIES_KEY|REDIS_EQUITIES_KEY|equities_key),\s*0,\s*([^)]+)\)",
                               path.read_text(encoding="utf-8")):
            found.append((path.name, stop.strip()))
    assert len(found) >= 5 and {stop for _, stop in found} == {"WATCHLIST_TRIM_STOP"}, found


def _names(n):
    return [f"Z{chr(65 + i // 26)}{chr(65 + i % 26)}" for i in range(n)]


def test_watched_names_the_socket_gave_up_to_the_live_focus_are_still_polled():
    watched = _names(120)
    focus = [f"H{n}" for n in _names(60)]
    streamed = set(tradfi.select_subscription_symbols(focus + watched))
    polled = set(tradfi.overflow_symbols(watched, streamed=streamed))
    assert len(streamed) <= lf.FINNHUB_TICK_SLOTS
    assert set(watched) - streamed <= polled                       # none falls between the socket and the poller


def test_before_the_first_subscription_the_selection_is_estimated_from_the_watchlist():
    watched = _names(80)
    assert tradfi.overflow_symbols(watched, streamed=set()) == tradfi.overflow_symbols(watched)
