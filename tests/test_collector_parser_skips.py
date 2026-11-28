"""K6 (27 Nov 2026): a collector parser that skips a record in an except handler counts it. A schema change upstream otherwise shows as nothing:
the reject counter stays 0 while every row is skipped."""
import ast
import pathlib

from shared.utils.collector_metrics import parser_skip
from shared.utils.metrics import _COUNTER_METRICS

ROOT = pathlib.Path(__file__).resolve().parents[1]

# Handlers that skip no record: trying the next date format, or ordinary control flow. Each is named so the exemption is visible; do not grow
# this list to get past the test.
NOT_A_RECORD = {
    ("collector-ais/main.py", "_parse_aisstream_time"),        # next time format
    ("collector-filings/main.py", "_report_age_days"),         # next date format
    ("collector-civic/main.py", "_overpass"),                  # timeout while waiting, control flow
    ("collector-tradfi/main.py", "_watchlist_pubsub_listener"),  # cancellation
    ("collector-tradfi/main.py", "sync_subscriptions"),        # wait timed out: the normal tick
}


def _silent_handlers():
    out = []
    for path in sorted(p for d in (ROOT / "services").glob("collector-*") for p in d.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        funcs = [n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))]
        for node in ast.walk(tree):
            if isinstance(node, ast.ExceptHandler) and all(isinstance(s, (ast.Continue, ast.Pass)) for s in node.body):
                owner = [f.name for f in funcs if f.lineno <= node.lineno <= f.end_lineno]
                out.append((f"{path.parent.name}/{path.name}", owner[-1] if owner else "?", node.lineno))
    return out


def test_no_collector_skips_a_record_in_silence():
    offenders = [f"{f}:{line} in {fn}" for f, fn, line in _silent_handlers() if (f, fn) not in NOT_A_RECORD]
    assert not offenders, f"count these with parser_skip(...) or swallowed(...): {offenders}"


def test_the_exemptions_still_exist():
    present = {(f, fn) for f, fn, _ in _silent_handlers()}
    assert NOT_A_RECORD <= present, f"stale exemption: {NOT_A_RECORD - present}"


def test_a_parser_skip_is_counted_under_its_collector_and_reason():
    key = "collector_rejected_reason:collector-parser-test:rows_from"
    before = _COUNTER_METRICS[key]
    parser_skip("collector-parser-test", "rows_from")
    assert _COUNTER_METRICS[key] == before + 1


def test_a_real_parser_counts_the_row_it_skips():
    import importlib.util
    spec = importlib.util.spec_from_file_location("sar_detection_skip_test", ROOT / "services" / "collector-sar" / "sar_detection.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    key = "collector_rejected_reason:collector-sar:count_targets"
    before = _COUNTER_METRICS[key]
    mod.count_targets(["not-a-number", None])
    assert _COUNTER_METRICS[key] == before + 1
