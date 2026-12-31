"""The second-model check of guidance leaves out the rows it has no label for (31 Dec 2026)."""
import re

from services.agents import extract_audit_job as job
from shared.utils import extract_audit as ea


def test_every_label_the_auditor_is_asked_about_is_one_it_may_give() -> None:
    assert "stated" not in ea.GUIDANCE_DIRECTIONS
    assert re.search(r"NOT \('guidance_stated' = ANY\(tags\)\)", job._GUIDANCE_SQL)
    asked = ea.SYSTEM_GUIDANCE.split("guidance: ")[1].split(". Answer")[0]
    assert set(re.findall(r"\w+", asked)) - {"or"} == set(ea.GUIDANCE_DIRECTIONS)
