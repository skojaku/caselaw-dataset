# -*- coding: utf-8 -*-
# @Author: Sadamori Kojaku
# @Date:   2026-05-17
# @Last Modified by:   Sadamori Kojaku
# @Last Modified time: 2026-05-18
"""
Convert CourtListener bulk data to the three JSON files used by the
caselaw preprocessing pipeline:

  - Legal_Citation_Dict.json   {cited_opinion_id: [citing_opinion_id, ...]}
  - Citation_Info_Dict.json    {opinion_id: {date, court, case_name, ...}}
  - court_hierarchy.json       [[supreme_name], [circuit_name, dist1, ...], ...]

Inputs are the slim, standard-CSV tables written by extract_columns.py (only
the columns used here), so everything fits in memory and polars can join it.

Outside Snakemake, pass the nine paths in the order of the rule's inputs and
outputs:

    python convert_to_json.py citation_map opinions clusters dockets courts \
        citations out_citation_dict out_info_dict out_court_hierarchy
"""
# %%
import csv
import json
import sys
from collections import defaultdict

import polars as pl

if "snakemake" in sys.modules:
    citation_map_file = snakemake.input["citation_map_file"]
    opinions_file = snakemake.input["opinions_file"]
    clusters_file = snakemake.input["clusters_file"]
    dockets_file = snakemake.input["dockets_file"]
    courts_file = snakemake.input["courts_file"]
    citations_file = snakemake.input["citations_file"]
    out_citation_dict = snakemake.output["citation_dict"]
    out_info_dict = snakemake.output["info_dict"]
    out_court_hierarchy = snakemake.output["court_hierarchy"]
else:
    (
        citation_map_file,
        opinions_file,
        clusters_file,
        dockets_file,
        courts_file,
        citations_file,
        out_citation_dict,
        out_info_dict,
        out_court_hierarchy,
    ) = sys.argv[1:10]


def read_str_csv(path, columns):
    """Read `columns` of a slim CSV with every column as a string."""
    return pl.read_csv(path, columns=columns, infer_schema_length=0)


# =============================================================================
# 1. Legal_Citation_Dict.json
#    {cited_opinion_id_str: [citing_opinion_id_int, ...]}
# =============================================================================
print("Building citation dict...")
citation = read_str_csv(citation_map_file, ["cited_opinion_id", "citing_opinion_id"])
citation_agg = citation.group_by("cited_opinion_id").agg(
    pl.col("citing_opinion_id").cast(pl.Int64, strict=False).drop_nulls()
)
citation_dict = {
    row["cited_opinion_id"]: row["citing_opinion_id"]
    for row in citation_agg.to_dicts()
}
del citation, citation_agg
with open(out_citation_dict, "w") as f:
    json.dump(citation_dict, f)
print(f"  {len(citation_dict):,} cited opinions written")

# =============================================================================
# 2. Citation_Info_Dict.json
#    {opinion_id_str: {date, date_is_approximate, court, court_id, case_name,
#                      case_name_full, cluster_id, cap_id, citations,
#                      precedential_status}}
#
#    Join chain:
#      opinions  →(cluster_id)→  opinion_clusters  →(docket_id)→  dockets  →(court_id)→  courts
#                                opinion_clusters  →(cluster_id)→ citations (reporter cites)
#
#    cap_id is the Caselaw Access Project case id, the last number in
#    filepath_json_harvard (law.free.cap.nys.25/843.4307136.json → 4307136);
#    null for opinions that did not come from CAP.
# =============================================================================
print("Loading courts...")
with open(courts_file, newline="", encoding="utf-8") as _f:
    courts_rows = list(csv.DictReader(_f))
court_id_to_name = {row["id"]: row["full_name"] for row in courts_rows}
courts = pl.DataFrame(
    {"court_id": list(court_id_to_name), "court": list(court_id_to_name.values())}
)

print("Loading clusters...")
clusters = read_str_csv(
    clusters_file,
    [
        "id",
        "date_filed",
        "date_filed_is_approximate",
        "case_name",
        "case_name_full",
        "precedential_status",
        "filepath_json_harvard",
        "docket_id",
    ],
).rename({"id": "cluster_id"})
print(f"  {clusters.height:,} clusters loaded")

print("Loading dockets...")
dockets = (
    pl.scan_csv(dockets_file, infer_schema_length=0)
    .select(pl.col("id").alias("docket_id"), "court_id")
    .join(clusters.lazy().select("docket_id").unique(), on="docket_id", how="semi")
    .collect()
)
print(f"  {dockets.height:,} dockets loaded")

print("Loading reporter citations...")
citations = (
    read_str_csv(citations_file, ["cluster_id", "volume", "reporter", "page", "type"])
    .with_columns(pl.col("type").cast(pl.Int64, strict=False))
    .sort("cluster_id", "type", "reporter", "volume", "page")
    .group_by("cluster_id", maintain_order=True)
    .agg(
        pl.concat_str("volume", "reporter", "page", separator=" ")
        .str.join("; ")
        .alias("citations")
    )
)
print(f"  {citations.height:,} clusters with reporter citations")

print("Joining opinions to metadata...")
info = (
    read_str_csv(opinions_file, ["id", "cluster_id"])
    .filter(pl.col("id").str.contains(r"^\d+$"))
    .join(clusters, on="cluster_id", how="inner")
    .join(dockets, on="docket_id", how="left")
    .join(courts, on="court_id", how="left")
    .join(citations, on="cluster_id", how="left")
    .select(
        "id",
        pl.col("date_filed").alias("date"),
        (pl.col("date_filed_is_approximate") == "t").alias("date_is_approximate"),
        pl.col("court").fill_null(""),
        pl.col("court_id").fill_null(""),
        "case_name",
        "case_name_full",
        pl.col("cluster_id").cast(pl.Int64),
        pl.col("filepath_json_harvard")
        .str.extract(r"\.(\d+)\.json$", 1)
        .cast(pl.Int64)
        .alias("cap_id"),
        "citations",
        "precedential_status",
    )
)
del clusters, dockets, citations

# Sanity check: nearly every opinion in the citation map should have metadata.
info_ids = set(info["id"])
cited_or_citing = set(citation_dict)
for v in citation_dict.values():
    cited_or_citing.update(str(x) for x in v)
coverage = sum(k in info_ids for k in cited_or_citing) / max(len(cited_or_citing), 1)
print(f"  metadata coverage of citation-map opinions: {coverage:.2%}")
if coverage < 0.5:
    raise RuntimeError(
        f"Only {coverage:.2%} of opinions in the citation map have metadata; "
        "CSV parsing is likely broken."
    )
del info_ids, cited_or_citing, citation_dict

# Stream the dict out row by row instead of materializing it in RAM.
with open(out_info_dict, "w") as f:
    f.write("{")
    first = True
    for batch in info.iter_slices(100_000):
        for row in batch.iter_rows(named=True):
            op_id = row.pop("id")
            f.write(("" if first else ",") + json.dumps(op_id) + ":" + json.dumps(row))
            first = False
    f.write("}")
print(f"  {info.height:,} opinions written")
del info

# =============================================================================
# 3. court_hierarchy.json
#    [[supreme_name], [circuit_name, dist1_name, dist2_name, ...], ...]
# =============================================================================
print("Building court hierarchy...")

courts_in_use = [row for row in courts_rows if row.get("in_use") == "t"]

# Canonical district-court-id → circuit-court-id mapping.
# Source: https://www.uscourts.gov/about-federal-courts/court-role-and-structure
DISTRICT_TO_CIRCUIT = {
    # First Circuit
    "med": "ca1", "nhd": "ca1", "mad": "ca1", "rid": "ca1", "prd": "ca1",
    # Second Circuit
    "ctd": "ca2", "nyed": "ca2", "nynd": "ca2", "nysd": "ca2", "nywd": "ca2", "vtd": "ca2",
    # Third Circuit
    "njd": "ca3", "paed": "ca3", "pamd": "ca3", "pawd": "ca3", "ded": "ca3", "vid": "ca3",
    "pennsylvaniad": "ca3",
    # Fourth Circuit
    "mdd": "ca4", "vaed": "ca4", "vawd": "ca4", "wvnd": "ca4", "wvsd": "ca4",
    "nced": "ca4", "ncmd": "ca4", "ncwd": "ca4", "scd": "ca4",
    "southcarolinaed": "ca4", "southcarolinawd": "ca4",
    # Fifth Circuit
    "txed": "ca5", "txnd": "ca5", "txsd": "ca5", "txwd": "ca5",
    "laed": "ca5", "lamd": "ca5", "lawd": "ca5", "orld": "ca5",
    "msnd": "ca5", "mssd": "ca5",
    # Sixth Circuit
    "kyed": "ca6", "kywd": "ca6", "mied": "ca6", "miwd": "ca6",
    "ohnd": "ca6", "ohsd": "ca6", "ohiod": "ca6",
    "tned": "ca6", "tnmd": "ca6", "tnwd": "ca6", "tennessed": "ca6",
    # Seventh Circuit
    "ilnd": "ca7", "ilsd": "ca7", "ilcd": "ca7", "illinoisd": "ca7", "illinoised": "ca7",
    "innd": "ca7", "insd": "ca7", "indianad": "ca7",
    "wied": "ca7", "wiwd": "ca7",
    # Eighth Circuit
    "ared": "ca8", "arwd": "ca8",
    "iand": "ca8", "iasd": "ca8",
    "mnd": "ca8",
    "moed": "ca8", "mowd": "ca8",
    "ned": "ca8", "ndd": "ca8", "sdd": "ca8",
    # Ninth Circuit
    "akd": "ca9", "azd": "ca9",
    "cand": "ca9", "caed": "ca9", "cacd": "ca9", "casd": "ca9", "californiad": "ca9",
    "hid": "ca9", "idd": "ca9", "mtd": "ca9", "nvd": "ca9", "ord": "ca9",
    "waed": "ca9", "wawd": "ca9",
    "gud": "ca9", "nmid": "ca9", "canalzoned": "ca9",
    # Tenth Circuit
    "cod": "ca10", "ksd": "ca10", "nmd": "ca10",
    "oked": "ca10", "oknd": "ca10", "okwd": "ca10",
    "utd": "ca10", "wyd": "ca10",
    # Eleventh Circuit
    "alnd": "ca11", "almd": "ca11", "alsd": "ca11",
    "flmd": "ca11", "flnd": "ca11", "flsd": "ca11",
    "gand": "ca11", "gamd": "ca11", "gasd": "ca11",
    # D.C. Circuit
    "dcd": "cadc",
    # Federal Circuit (specialized)
    "uscfc": "cafc",
}

scotus_id = "scotus"
circuit_ids = set(
    row["id"] for row in courts_in_use
    if row.get("jurisdiction") == "F" and row["id"] not in {scotus_id, "usjc"}
)

circuit_to_districts = defaultdict(list)
for d_id, c_id in DISTRICT_TO_CIRCUIT.items():
    name = court_id_to_name.get(d_id)
    if name and c_id in circuit_ids:
        circuit_to_districts[c_id].append(name)

scotus_name = court_id_to_name.get(scotus_id, "Supreme Court of the United States")
hierarchy = [[scotus_name]]
for c_id in sorted(circuit_ids):
    circuit_name = court_id_to_name.get(c_id, c_id)
    districts = sorted(circuit_to_districts.get(c_id, []))
    hierarchy.append([circuit_name] + districts)

with open(out_court_hierarchy, "w") as f:
    json.dump(hierarchy, f, indent=2)
print(f"  {len(hierarchy)} entries (1 supreme + {len(hierarchy)-1} circuits)")
