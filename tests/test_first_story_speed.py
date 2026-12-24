"""The novelty score is worked out from running counts instead of a refit for every headline (24 December 2026). The answers must be the ones
scikit-learn gives, including which words it drops when the window holds more than max_features of them."""
import random

import numpy as np
import pytest
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity

from shared.utils.streaming_detectors import FirstStoryDetector

WORDS = [f"{a}{b}" for a in ("oil", "bank", "ship", "chip", "rate", "deal", "strike", "court") for b in ("s", "ing", "er", "ed", "land", "port", "x", "y")]


def _refitted(texts, max_features):
    vectorizer = TfidfVectorizer(max_features=max_features, min_df=1, stop_words="english", ngram_range=(1, 2), sublinear_tf=True)
    matrix = vectorizer.fit_transform(texts)
    return round(max(0.0, min(1.0, 1.0 - float(np.max(cosine_similarity(vectorizer.transform([texts[-1]]), matrix[:-1]))))), 4)


@pytest.mark.parametrize("max_features", [10_000, 150])
def test_the_scores_are_scikit_learns(max_features):
    rng, window = random.Random(3), 40
    fsd, texts = FirstStoryDetector(window_size=window, max_features=max_features), []
    for i in range(160):
        text = " ".join(rng.choices(WORDS, k=rng.randint(3, 25))) if i % 9 else rng.choice(texts or ["oils banking"])
        texts.append(text)
        score = fsd.score_novelty(text)
        if i >= 2:
            assert score == _refitted(texts[-window:], max_features), i
    assert len(fsd._texts) == window
    assert set(fsd._ids) == set(fsd._terms) and len(fsd._terms) == len(fsd._term_ids) == int((fsd._stories > 0).sum())      # nothing left behind


def test_a_story_of_stop_words_alone_is_new_and_harms_nothing():
    fsd = FirstStoryDetector()
    for text in ("oil rises on supply fears", "bank fails in ohio", "court blocks merger"):
        fsd.score_novelty(text)
    assert fsd.score_novelty("what is this and why") == 1.0
    assert fsd.score_novelty("oil rises on supply fears") == 0.0
