"""
Caselaw Dataset Pipeline

Streams CourtListener bulk CSV data from S3, keeping only the columns the
pipeline uses, and preprocesses it into structured tables (cases, citations,
court categories).

Two output directories:
  - preprocessed_unfiltered/: all cases
  - preprocessed/: filtered to largest weakly connected component only

Usage:
    snakemake --cores all     # Run full pipeline
    snakemake -n              # Dry run
    snakemake download        # Download (slimmed) CSVs only
    snakemake convert_to_json # Convert CSVs to JSON only
"""

import sys
from os.path import join as j

configfile: "config.yaml"

# =============================================================================
# Directories
# =============================================================================

RAW_DIR = config["raw_dir"]         # CourtListener bulk CSVs go here
JSON_DIR = config.get("json_dir", j(RAW_DIR, "json"))  # converted JSON files
OUTPUT_DIR = config["output_dir"]
UNFILTERED_DIR = OUTPUT_DIR + "_unfiltered"

# =============================================================================
# Bulk data snapshot date (set in config.yaml)
# =============================================================================

DATE = config.get("bulk_data_date", "2026-03-31")
S3_BASE = "https://com-courtlistener-storage.s3-us-west-2.amazonaws.com/bulk-data"

# =============================================================================
# Raw CSV inputs (streamed from S3, slimmed to these columns)
#
# The full opinions table is ~324 GB because it carries opinion text; only
# its id -> cluster_id map is needed, so nothing large is ever written.
# =============================================================================

COLUMNS = {
    "citation-map": ["cited_opinion_id", "citing_opinion_id"],
    "opinions": ["id", "cluster_id"],
    "opinion-clusters": [
        "id",
        "date_filed",
        "date_filed_is_approximate",
        "case_name",
        "case_name_full",
        "precedential_status",
        "filepath_json_harvard",
        "docket_id",
    ],
    "dockets": ["id", "court_id"],
    "courts": ["id", "full_name", "in_use", "jurisdiction"],
    "citations": ["cluster_id", "volume", "reporter", "page", "type"],
}


def slim_csv(table):
    return j(RAW_DIR, f"{table}-{DATE}.slim.csv")


CITATION_MAP_CSV = slim_csv("citation-map")
OPINIONS_CSV = slim_csv("opinions")
CLUSTERS_CSV = slim_csv("opinion-clusters")
DOCKETS_CSV = slim_csv("dockets")
COURTS_CSV = slim_csv("courts")
CITATIONS_CSV = slim_csv("citations")

# =============================================================================
# Converted JSON files (input to the build pipeline)
# =============================================================================

CITATION_DICT_JSON = j(JSON_DIR, "Legal_Citation_Dict.json")
INFO_DICT_JSON = j(JSON_DIR, "Citation_Info_Dict.json")
COURT_HIERARCHY_JSON = j(JSON_DIR, "court_hierarchy.json")

# =============================================================================
# Unfiltered outputs
# =============================================================================

UF_CITATION_NET = j(UNFILTERED_DIR, "citation_net.npz")
UF_PAPER_TABLE = j(UNFILTERED_DIR, "paper_table.csv")
UF_COURT_TABLE = j(UNFILTERED_DIR, "court_table.csv")
UF_CATEGORY_TABLE = j(UNFILTERED_DIR, "category_table.csv")
UF_PAPER_CATEGORY_TABLE = j(UNFILTERED_DIR, "paper_category_table.csv")

# =============================================================================
# Final filtered outputs
# =============================================================================

CITATION_NET = j(OUTPUT_DIR, "citation_net.npz")
PAPER_TABLE = j(OUTPUT_DIR, "paper_table.csv")
COURT_TABLE = j(OUTPUT_DIR, "court_table.csv")
CATEGORY_TABLE = j(OUTPUT_DIR, "category_table.csv")
PAPER_CATEGORY_TABLE = j(OUTPUT_DIR, "paper_category_table.csv")

# =============================================================================
# Rules
# =============================================================================

rule all:
    input:
        CITATION_NET,
        PAPER_TABLE,
        COURT_TABLE,
        CATEGORY_TABLE,
        PAPER_CATEGORY_TABLE,


# -----------------------------------------------------------------------------
# Download
# -----------------------------------------------------------------------------

rule download:
    """Download all required CourtListener bulk CSVs from S3."""
    input:
        [slim_csv(t) for t in COLUMNS],


rule download_csv:
    """Stream one bulk CSV from S3 and keep only the columns in COLUMNS."""
    output:
        j(RAW_DIR, "{table}-" + DATE + ".slim.csv"),
    wildcard_constraints:
        table="|".join(COLUMNS),
    params:
        url=lambda wc: f"{S3_BASE}/{wc.table}-{DATE}.csv.bz2",
        columns=lambda wc: " ".join(COLUMNS[wc.table]),
        python=sys.executable,
    shell:
        "curl -sSf --retry 3 '{params.url}' | bzcat"
        " | '{params.python}' scripts/extract_columns.py {params.columns} > '{output}'"


# -----------------------------------------------------------------------------
# Convert CSVs → JSON
# -----------------------------------------------------------------------------

rule convert_to_json:
    """Convert CourtListener CSV bulk data to the three JSON files."""
    input:
        citation_map_file = CITATION_MAP_CSV,
        opinions_file = OPINIONS_CSV,
        clusters_file = CLUSTERS_CSV,
        dockets_file = DOCKETS_CSV,
        courts_file = COURTS_CSV,
        citations_file = CITATIONS_CSV,
    output:
        citation_dict = CITATION_DICT_JSON,
        info_dict = INFO_DICT_JSON,
        court_hierarchy = COURT_HIERARCHY_JSON,
    script:
        "scripts/convert_to_json.py"


# -----------------------------------------------------------------------------
# Build (from JSON)
# -----------------------------------------------------------------------------

rule build_citation_net:
    input:
        node_data_file = INFO_DICT_JSON,
        link_data_file = CITATION_DICT_JSON,
        court_data_file = COURT_HIERARCHY_JSON,
    output:
        net_file = UF_CITATION_NET,
        node_table_file = UF_PAPER_TABLE,
        court_table_file = UF_COURT_TABLE,
    script:
        "scripts/build_citation_net.py"


rule build_category_table:
    input:
        input_file = UF_PAPER_TABLE,
        court_hierarchy_file = COURT_HIERARCHY_JSON,
    output:
        output_paper_category_table_file = UF_PAPER_CATEGORY_TABLE,
        output_category_table_file = UF_CATEGORY_TABLE,
    script:
        "scripts/build_category_table.py"


rule filter_to_lcc:
    input:
        net_file = UF_CITATION_NET,
        paper_table_file = UF_PAPER_TABLE,
        paper_category_table_file = UF_PAPER_CATEGORY_TABLE,
        category_table_file = UF_CATEGORY_TABLE,
        court_table_file = UF_COURT_TABLE,
    output:
        net_file = CITATION_NET,
        paper_table_file = PAPER_TABLE,
        paper_category_table_file = PAPER_CATEGORY_TABLE,
        category_table_file = CATEGORY_TABLE,
        court_table_file = COURT_TABLE,
    script:
        "scripts/filter_to_lcc.py"
