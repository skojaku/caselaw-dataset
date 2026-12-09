import csv
import io
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from extract_columns import extract_columns  # noqa: E402

# PostgreSQL COPY ... CSV ESCAPE '\': quotes inside fields are \", backslashes
# are \\, and fields may span lines.
COURTLISTENER_CSV = (
    'id,case_name,html,cluster_id\n'
    '"1","Smith v. \\"Jones\\", Inc.","<p>line one\nline two</p>","10"\n'
    '"2","A \\\\ B","","20"\n'
    '"3","truncated row"\n'
    '"4","Doe v. Roe",,"40"\n'
)


def test_keeps_named_columns_and_unescapes():
    out = io.StringIO()
    n, bad = extract_columns(
        io.StringIO(COURTLISTENER_CSV), out, ["id", "case_name", "cluster_id"],
        log=io.StringIO(),
    )
    assert (n, bad) == (3, 1)
    rows = list(csv.reader(io.StringIO(out.getvalue())))
    assert rows == [
        ["id", "case_name", "cluster_id"],
        ["1", 'Smith v. "Jones", Inc.', "10"],
        ["2", "A \\ B", "20"],
        ["4", "Doe v. Roe", "40"],
    ]


def test_missing_column_raises():
    try:
        extract_columns(io.StringIO(COURTLISTENER_CSV), io.StringIO(), ["nope"])
    except ValueError as e:
        assert "nope" in str(e)
    else:
        raise AssertionError("expected ValueError")
