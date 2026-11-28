"""Every relationship the supervisor writes is merged on its two end nodes and its type only. A property inside the relationship pattern would make
a second proposal with different values create a second edge (22 Vessel-to-Flag duplicates were found and purged on 25 Nov 2026; their cause
was not proven, and the writers already merged this way)."""
import pathlib
import re

SOURCE = (pathlib.Path(__file__).resolve().parents[1] / "services" / "agents" / "supervisor.py").read_text(encoding="utf8")


def test_relationship_merges_carry_no_properties():
    merges = re.findall(r"MERGE\s*\(a\)-\[r:([^\]]*)\]->\(b\)", SOURCE)
    assert merges, "the supervisor's relationship writers moved: point this guard at them"
    assert all("{{" not in m and m.strip().startswith("{relation}") for m in merges), merges
    assert len(re.findall(r"MERGE\s*\([a-z]\)-\[", SOURCE)) == len(merges)          # no other relationship MERGE shape slipped in
