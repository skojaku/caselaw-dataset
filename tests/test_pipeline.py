"""Run the whole Snakemake pipeline (minus the download) on a tiny fixture."""

import subprocess
import sys
from pathlib import Path

import pandas as pd
from scipy import sparse

REPO = Path(__file__).resolve().parents[1]
DATE = "2000-01-01"

# Slim tables, as extract_columns.py writes them (standard CSV).
SLIM = {
    "courts": """id,full_name,in_use,jurisdiction
scotus,Supreme Court of the United States,t,F
ca1,Court of Appeals for the First Circuit,t,F
med,"District Court, D. Maine",t,FD
nc,Supreme Court of North Carolina,t,S
""",
    "dockets": """id,court_id
d1,scotus
d2,ca1
d3,med
d4,nc
d5,med
d9,ca1
""",
    "opinion-clusters": """id,date_filed,date_filed_is_approximate,case_name,case_name_full,precedential_status,filepath_json_harvard,docket_id
1,1954-05-17,f,Brown v. Board of Education,Brown et al. v. Board of Education of Topeka et al.,Published,law.free.cap.us.347/483.11303315.json,d1
2,1960-03-01,f,"Smith v. ""Jones"", Inc.",,Published,law.free.cap.f2d.270/1.1234567.json,d2
3,1970-01-01,t,Doe v. Roe,,Published,,d3
4,1980-06-30,f,State v. Poe,,Published,,d4
5,1990-01-02,f,Lone v. Case,,Unpublished,,d5
""",
    "opinions": """id,cluster_id
101,1
102,1
201,2
301,3
401,4
501,5
""",
    "citations": """cluster_id,volume,reporter,page,type
1,347,U.S.,483,1
1,74,S. Ct.,686,1
2,270,F.2d,1,1
""",
    # 999 and 601 are cited but have no metadata; {501, 601} is a second
    # component and 102 is isolated, so the LCC keeps 101, 201, 301, 401, 999.
    "citation-map": """cited_opinion_id,citing_opinion_id
101,201
201,301
101,301
101,401
101,999
601,501
""",
}


def test_pipeline_end_to_end(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    for table, text in SLIM.items():
        (raw / f"{table}-{DATE}.slim.csv").write_text(text)
    out = tmp_path / "preprocessed"
    subprocess.run(
        [
            sys.executable, "-m", "snakemake", "--cores", "1", "--quiet",
            "--rerun-triggers", "mtime",
            "--config", f"raw_dir={raw}", f"json_dir={raw / 'json'}",
            f"output_dir={out}", f"bulk_data_date={DATE}",
        ],
        cwd=REPO, check=True,
    )

    papers = pd.read_csv(out / "paper_table.csv", dtype={"cap_id": "Int64"})
    assert papers["opinion_id"].tolist() == [101, 201, 301, 401, 999]
    assert papers["paper_id"].tolist() == [0, 1, 2, 3, 4]
    brown = papers.iloc[0]
    assert brown["case_name"] == "Brown v. Board of Education"
    assert brown["venue"] == "Supreme Court of the United States"
    assert brown["venueType"] == "Supreme"
    assert brown["court_id"] == "scotus"
    assert brown["cap_id"] == 11303315
    assert brown["cluster_id"] == 1
    assert brown["citations"] == "74 S. Ct. 686; 347 U.S. 483"
    assert brown["date"] == "1954-05-17"
    assert papers.iloc[1]["case_name"] == 'Smith v. "Jones", Inc.'
    assert papers.iloc[1]["venueType"] == "Appeals"
    assert papers.iloc[2]["venueType"] == "District"
    assert bool(papers.iloc[2]["date_is_approximate"]) is True
    assert pd.isna(papers.iloc[2]["cap_id"])
    assert pd.isna(papers.iloc[4]["case_name"])  # 999: cited, no metadata

    # ids stay integers in the CSV text, not 11303315.0
    text = (out / "paper_table.csv").read_text()
    assert "11303315," in text and "11303315.0" not in text

    net = sparse.load_npz(out / "citation_net.npz")
    assert net.shape == (5, 5)
    # net[i, j] = 1: case i cites case j
    assert sorted(zip(*net.nonzero())) == [(1, 0), (2, 0), (2, 1), (3, 0), (4, 0)]
