"""mapper_utils.primary_name: the one reading of a record's primary name,
for the periods_by_name keys and the parenthetical place rules, which had
a version each."""

from lux_pipeline.artifacts import periods
from lux_pipeline.artifacts.rules import places
from lux_pipeline.process.utils.mapper_utils import PRIMARY_NAME, primary_name

PRIMARY = {"id": PRIMARY_NAME, "type": "Type"}
ALTERNATE = {"id": "http://vocab.getty.edu/aat/300264273", "type": "Type"}


def name(content, *cxns, typ="Name"):
    out = {"content": content, "classified_as": list(cxns)}
    if typ is not None:
        out["type"] = typ
    return out


def test_the_first_primary_name():
    rec = {"_label": "L", "identified_by": [name("Alt", ALTERNATE), name("First", PRIMARY),
                                            name("Second", PRIMARY)]}
    assert primary_name(rec) == "First"


def test_a_blank_primary_name_is_no_name():
    rec = {"_label": "Label (France)", "identified_by": [name("  ", PRIMARY), name("Next", PRIMARY)]}
    assert primary_name(rec) == "Next"
    rec["identified_by"].pop()
    assert primary_name(rec) == "Label (France)"


def test_a_name_with_no_type_counts_but_not_another_type():
    assert primary_name({"identified_by": [name("Untyped", PRIMARY, typ=None)]}) == "Untyped"
    assert primary_name({"_label": "L", "identified_by": [name("Ident", PRIMARY, typ="Identifier")]}) == "L"


def test_stripped_and_empty():
    assert primary_name({"identified_by": [name(" Paris (France) ", PRIMARY)]}) == "Paris (France)"
    assert primary_name({"_label": " Label "}) == "Label"
    assert primary_name({}) == ""
    assert primary_name({"_label": 3, "identified_by": [name(None, PRIMARY), "junk"]}) == ""


def test_both_artifacts_read_this_one():
    assert periods.primary_name is primary_name
    assert places.primary_name is primary_name
