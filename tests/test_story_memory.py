"""Days of headlines remembered: what is new, what repeats, and what adds something to a known story (24 December 2026)."""
import time

import pytest

from shared.utils import headline_facts
from shared.utils.story_memory import NEW, REPEAT, UPDATE, StoryMemory, words

HOUR = 3600.0
START = 1_790_000_000.0


@pytest.fixture
def look():
    memory, count = StoryMemory(), iter(range(10_000))
    for i in range(300):        # words are weighed by how rare they are, so the memory needs other news in it
        memory.add(f"other{i}", f"Company{i} plans to buy deal billion files kill three talk", START - HOUR)

    def run(title, hours, stored=True):
        event_id = f"e{next(count)}"
        out = memory.look(event_id, title, START + hours * HOUR, headline_facts.read(title)[0], headline_facts.numbers_in(title))
        if stored:
            memory.mark_stored(event_id)
        return out
    run.memory = memory
    return run


def test_a_repeat_a_new_fact_and_another_story(look):
    assert look("Honeywell to buy Novar", 0).kind == NEW
    again = look("Honeywell agrees to buy Novar", 2)
    assert (again.kind, again.thread_id, again.earlier_id, again.reports, again.hours_since) == (REPEAT, "e0", "e0", 2, 2.0)
    priced = look("Honeywell to buy Novar in $1.7 billion deal", 5)
    assert priced.kind == UPDATE and priced.thread_id == "e0" and priced.added == ["$1.7 billion"]
    assert look("Honeywell opens plant in Ohio", 6).kind == NEW


def test_the_same_event_at_another_company_is_another_story(look):
    look("Ford recalls 300,000 trucks over brake fault", 0)
    assert look("Toyota recalls 300,000 trucks over brake fault", 3).kind == NEW


def test_a_reversal_is_an_update_and_a_denial_too(look):
    look("Sprint in talks to buy Nextel", 0)
    assert look("Sprint denies talks to buy Nextel", 4).kind == UPDATE


def test_a_quiet_story_comes_back_only_on_the_same_fact(look):
    look("Three soldiers killed in Baghdad roadside blast", 0)
    assert look("Three soldiers killed in Baghdad roadside blast", 72).kind == NEW          # another day's news
    look("Novell files antitrust suit against Microsoft", 80)
    back = look("Novell files antitrust suit against Microsoft over WordPerfect", 170)
    assert back.kind == REPEAT and back.thread_id == "e2"


def test_a_second_read_gives_the_first_answer():
    memory = StoryMemory()
    first = memory.look("a", "Honeywell to buy Novar", START)
    assert memory.look("a", "Honeywell to buy Novar", START) is first and len(memory) == 1


def test_an_earlier_report_that_was_never_stored_is_not_linked(look):
    look("Honeywell to buy Novar", 0, stored=False)
    assert look("Honeywell agrees to buy Novar", 1).earlier_id is None


def test_old_headlines_leave_nothing_behind():
    memory = StoryMemory(days=1, max_headlines=50)
    for i in range(200):
        memory.look(f"e{i}", f"Company{i} opens plant{i} in town{i % 7}", START + i * 60)
    assert len(memory) == 50 and sum(memory._reports.values()) == 50 and set(memory._latest) == set(memory._reports)
    memory.look("late", "Something else entirely happens today", START + 40 * HOUR)
    assert len(memory) == 1 and set(memory._with) == words("Something else entirely happens today")


def test_a_full_memory_stays_quick():
    memory = StoryMemory()
    for i in range(20_000):
        memory.add(f"e{i}", f"stocks rise as oil falls {i} name{i % 3000} deal", START + i)
    began = time.perf_counter()
    for i in range(50):
        memory.look(f"n{i}", f"stocks rise as oil falls name{i} merger", START + 20_001 + i)
    assert (time.perf_counter() - began) / 50 < 0.05
