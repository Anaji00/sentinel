"""Dead sources retired on 4 Dec 2026 stay retired and visible: Reddit, un_news and the Cboe chain pass. Stored rows are untouched."""
from pathlib import Path

from shared.utils import source_refusal as sr
from shared.utils.source_health import RETIRED

ROOT = Path(__file__).resolve().parent.parent


def test_source_health_names_the_retired_feeds() -> None:
    assert "404" in RETIRED["reddit"] and "404" in RETIRED["un_news"]


def test_a_real_report_lists_the_retired_cboe_pass_and_says_what_is_missing(monkeypatch) -> None:
    monkeypatch.delenv("CBOE_CHAINS", raising=False)
    out = sr.merge_into_report({"generated_at": "t", "counts": {"retired": 2}, "sources": []}, [])
    row = next(s for s in out["sources"] if s["source"] == "cboe_chains")
    assert row["status"] == "retired" and "missing" in row["why"] and out["counts"]["retired"] == 5
    monkeypatch.setenv("CBOE_CHAINS", "1")
    assert "cboe_chains" not in {s["source"] for s in sr.merge_into_report({"generated_at": "t", "counts": {}, "sources": []}, [])["sources"]}


def test_retired_feeds_stay_named_after_their_events_age_out_and_are_never_listed_twice(monkeypatch) -> None:
    monkeypatch.delenv("REDDIT_ENABLED", raising=False)
    gone = sr.merge_into_report({"generated_at": "t", "counts": {}, "sources": []}, [])
    assert {"reddit", "un_news"} <= {s["source"] for s in gone["sources"]}
    row = {"source": "reddit", "type": "social_signal", "status": "retired", "why": "w", "per_day": 1.0}
    kept = sr.merge_into_report({"generated_at": "t", "counts": {"retired": 1}, "sources": [row]}, [])
    assert [s for s in kept["sources"] if s["source"] == "reddit"] == [row]
    assert kept["counts"]["retired"] == sum(1 for s in kept["sources"] if s["status"] == "retired")
    monkeypatch.setenv("REDDIT_ENABLED", "1")
    assert "reddit" not in {s["source"] for s in sr.merge_into_report({"generated_at": "t", "counts": {}, "sources": []}, [])["sources"]}


def test_the_collectors_do_not_poll_them_by_default() -> None:
    news = (ROOT / "services/collector-news/main.py").read_text(encoding="utf-8")
    assert '("un_news",' not in news
    social = (ROOT / "services/collector-social/main.py").read_text(encoding="utf-8")
    assert 'os.getenv("REDDIT_ENABLED", "0")' in social and "if REDDIT_ENABLED:" in social
    cboe = (ROOT / "services/collector-tradfi/cboe_chains.py").read_text(encoding="utf-8")
    assert 'os.getenv("CBOE_CHAINS", "0")' in cboe
