# caselaw-dataset

Snakemake pipeline that downloads [CourtListener](https://www.courtlistener.com/) bulk data from S3 and preprocesses it into structured tables for citation network analysis.

No PostgreSQL required — the pipeline streams CSV snapshots, keeps only the columns it uses, converts them to JSON, then builds the final outputs.

## Outputs

The pipeline produces two sets of outputs:

- **`preprocessed_unfiltered/`** — all cases
- **`preprocessed/`** — filtered to the largest weakly connected component (LCC) of the citation network, with contiguous re-indexed IDs

| File | Description |
|------|-------------|
| `paper_table.csv` | Case metadata, one row per opinion (see below) |
| `citation_net.npz` | Citation network (scipy sparse CSR matrix); `net[i,j]=1` means case i cites case j |
| `court_table.csv` | Court hierarchy (venue, parent, venueType: Supreme/Appeals/District) |
| `category_table.csv` | Category labels derived from court hierarchy |
| `paper_category_table.csv` | Case–category assignments (main_class_id, sub_class_id) |

In the **filtered** output, all IDs are re-mapped to contiguous ranges starting from 0.

### `paper_table.csv` columns

| Column | Description |
|--------|-------------|
| `paper_id` | Row/column index in `citation_net.npz` |
| `opinion_id` | CourtListener opinion id |
| `cluster_id` | CourtListener opinion cluster (a case; majority, dissents, etc. share one) |
| `cap_id` | Caselaw Access Project case id, parsed from the cluster's `filepath_json_harvard`; empty for opinions not from CAP |
| `date`, `year`, `frac_year` | Date filed |
| `date_is_approximate` | CourtListener's `date_filed_is_approximate` flag |
| `venue`, `court_id` | Court full name and CourtListener court id |
| `venueType`, `parent` | Supreme/Appeals/District and parent court (federal courts only) |
| `case_name`, `case_name_full` | Short and full case names |
| `citations` | Reporter citations, e.g. `74 S. Ct. 686; 347 U.S. 483` |
| `precedential_status` | Published, Unpublished, ... |

Opinions that appear in the citation map but have no metadata keep their row with empty metadata.

## Dataset statistics (2026-09-30 snapshot)

| | Unfiltered | Filtered (LCC) |
|-|-----------|----------------|
| Opinions (nodes) | 10,905,574 | 8,095,643 |
| Citations (edges) | 78,404,647 | 78,370,927 |

The unfiltered network includes 2,756,274 opinions that neither cite nor are cited; 99.3% of the other 8,149,300 are in the LCC. In the LCC, 67% of opinions have a `cap_id` and 77% have reporter `citations`.

## Requirements

### Disk space and network

The pipeline transfers about 63 GB of compressed CSVs (the opinions table alone is ~55 GB compressed, ~324 GB uncompressed, because it carries full opinion text). Each table is decompressed on the fly and only the needed columns are written (`scripts/extract_columns.py`), so the uncompressed tables never touch the disk.

### Software

[uv](https://docs.astral.sh/uv/), `curl`, and `bzcat`. `uv sync` installs the Python dependencies; run commands with `uv run`.

## Setup

### 1. Configure paths

Edit `config.yaml`:

```yaml
raw_dir: "data/raw"                 # slimmed CourtListener CSVs
json_dir: "data/json"               # converted JSON files
output_dir: "data/preprocessed"     # final outputs

bulk_data_date: "2026-09-30"        # snapshot date (see below)
```

### 2. Choose a snapshot date

CourtListener releases quarterly bulk snapshots. To list available dates:

Browse <https://com-courtlistener-storage.s3-us-west-2.amazonaws.com/list.html?prefix=bulk-data/> (or `aws s3 ls s3://com-courtlistener-storage/bulk-data/ --no-sign-request | grep citation-map`) and set `bulk_data_date` in `config.yaml` to a date that appears there.

## Usage

```bash
uv sync

# Dry run
uv run snakemake -n

# Run full pipeline (uses all available cores)
uv run snakemake --cores all

# Download (slimmed) CSVs only
uv run snakemake --cores all download

# Tests (runs the pipeline on a tiny fixture, no download)
uv run pytest
```

The download step is limited by decompressing the opinions table and takes on the order of an hour.

## Pipeline

```
S3 (com-courtlistener-storage)
  → download_csv           Stream citation-map, opinions, opinion-clusters, dockets,
                           courts, citations (.csv.bz2 → *.slim.csv, needed columns only)
  → convert_to_json        Convert CSVs to three JSON files:
                             Legal_Citation_Dict.json
                             Citation_Info_Dict.json
                             court_hierarchy.json
  → build_citation_net     Parse JSON → citation_net.npz, paper_table.csv, court_table.csv
  → build_category_table   Map courts to category hierarchy → category_table.csv, paper_category_table.csv
  → filter_to_lcc          Filter to LCC, re-index all IDs, write final outputs
```

### JSON file formats

**`Legal_Citation_Dict.json`**
```json
{"cited_opinion_id": [citing_opinion_id, ...], ...}
```

**`Citation_Info_Dict.json`**
```json
{"opinion_id": {"date": "YYYY-MM-DD", "date_is_approximate": false, "court": "Court Name", "court_id": "scotus",
                "case_name": "...", "case_name_full": "...", "cluster_id": 123, "cap_id": 456,
                "citations": "347 U.S. 483", "precedential_status": "Published"}, ...}
```

**`court_hierarchy.json`**
```json
[
  ["Supreme Court of the United States"],
  ["Court of Appeals for the First Circuit", "District Court, D. Maine", ...],
  ...
]
```

**`build_citation_net`** parses the JSON files, assigns contiguous `paper_id`s, constructs a scipy sparse CSR citation matrix, and extracts the court hierarchy tree.

**`build_category_table`** maps each case to its court circuit (sub-category) and court level (Supreme/Appeals/District as main category).

**`filter_to_lcc`** finds the largest weakly connected component, re-maps `paper_id`s to contiguous integers, and rebuilds all output tables.
