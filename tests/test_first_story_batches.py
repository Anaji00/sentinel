"""The first-story detector under the way enrichment uses it (24 Dec 2026): a batch of headlines scored from worker threads at once, and the
same message read a second time after a rewind. Unlocked, 500 public headlines in batches of 15 kept 12%, against 72% one at a time; a second
read scored its own first copy and lost 48 of 48."""
import random
from concurrent.futures import ThreadPoolExecutor

import pytest

pytest.importorskip("sklearn")

from shared.utils import quiet_failures
from shared.utils.streaming_detectors import FirstStoryDetector

_WORDS = """refinery outage pipeline merger lawsuit recall earnings guidance dividend strike tariff drought harvest satellite vaccine
 chipmaker airline railway shipyard uranium lithium auction default downgrade buyout settlement resignation cyberattack earthquake""".split()


def _headlines(n):
    rng = random.Random(7)
    return [f"{' '.join(rng.sample(_WORDS, 5))} number{i}" for i in range(n)]


def _failures():
    return quiet_failures.snapshot().get("shared.first_story.novelty", {}).get("count", 0)


def test_a_batch_scored_at_once_has_no_failed_scores():
    fsd, before = FirstStoryDetector(window_size=100), _failures()
    with ThreadPoolExecutor(15) as pool:
        scores = list(pool.map(fsd.score_novelty, _headlines(120)))
    assert _failures() == before
    assert min(scores) > 0.0                    # every headline differs, so none may match itself exactly
    assert 0.5 not in scores


def test_a_second_read_of_a_message_gives_its_first_score():
    fsd = FirstStoryDetector()
    stories = {f"id-{i}": h for i, h in enumerate(_headlines(20))}
    first = {k: fsd.score_novelty(h, "", k) for k, h in stories.items()}
    held = len(fsd._texts)
    assert {k: fsd.score_novelty(h, "", k) for k, h in stories.items()} == first
    assert len(fsd._texts) == held              # and it is not in the window twice


def test_another_message_with_the_same_words_is_still_a_repeat():
    fsd = FirstStoryDetector()
    for i, h in enumerate(_headlines(5)):
        fsd.score_novelty(h, "", f"id-{i}")
    assert fsd.score_novelty(_headlines(5)[0], "", "another-feed") < 0.05


def test_a_failed_measurement_is_counted_and_leaves_nothing_behind(monkeypatch):
    fsd, before = FirstStoryDetector(), _failures()
    for i, h in enumerate(_headlines(4)):
        fsd.score_novelty(h, "", f"id-{i}")

    def broken(*_a, **_k):
        raise ValueError("Vocabulary not fitted")

    with monkeypatch.context() as m:
        m.setattr(fsd, "_nearest", broken)       # the window's own arithmetic since 24 Dec 2026; it was scikit-learn's fit_transform
        assert fsd.score_novelty("orchard floods close the northern railway", "", "late") == 0.5
    assert _failures() == before + 1
    assert fsd.score_novelty("orchard floods close the northern railway", "", "late") > 0.5


def test_the_remembered_scores_are_bounded():
    fsd = FirstStoryDetector(window_size=10)
    for i, h in enumerate(_headlines(30)):
        fsd.score_novelty(h, "", f"id-{i}")
    assert len(fsd._scored) == 10


def test_the_word_overlap_fallback_keeps_no_more_than_the_window() -> None:
    fsd = FirstStoryDetector(window_size=10)
    fsd._texts.clear()
    for i in range(50):
        assert 0.0 <= fsd._keyword_fallback(f"story number {i}") <= 1.0
    assert len(fsd._texts) == 10 and fsd._texts[-1] == "story number 49"
