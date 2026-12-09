# %%
import gzip
import sys

import numpy as np
import pandas as pd
import ujson
from scipy import sparse

if "snakemake" in sys.modules:
    # Input
    node_data_file = snakemake.input["node_data_file"]
    link_data_file = snakemake.input["link_data_file"]
    court_data_file = snakemake.input["court_data_file"]
    output_net_file = snakemake.output["net_file"]
    output_node_table_file = snakemake.output["node_table_file"]
    output_court_table_file = snakemake.output["court_table_file"]
else:
    node_data_file = "../../../data/Data/Raw/Citation_Info_Dict.json"
    link_data_file = "../../../data/Data/Raw/Legal_Citation_Dict.json"
    court_data_file = "../../../data/Data/Raw/court_hierarchy.json"
    output_net_file = "../../../data/Data/legcitv2/preprocessed/citation_net.npz"
    output_node_table_file = "../../../data/Data/legcitv2/preprocessed/paper_table.csv"
    output_court_table_file = "../../../data/Data/legcitv2/preprocessed/court_table.csv"

# %%
# Load
#

with open(node_data_file, "r") as f:
    node_data = ujson.load(f)

with open(court_data_file, "r") as f:
    court_data = ujson.load(f)

with open(link_data_file, "r") as f:
    edge_data = ujson.load(f)

# One DataFrame per cited opinion costs minutes and gigabytes at 77M edges;
# build the two columns with numpy instead.
citing_lists = list(edge_data.values())
edge_table = pd.DataFrame(
    {
        "cited": np.repeat(
            np.array(list(edge_data.keys()), dtype=np.int64),
            [len(c) for c in citing_lists],
        ),
        "citing": np.fromiter(
            (x for c in citing_lists for x in c),
            dtype=np.int64,
            count=sum(len(c) for c in citing_lists),
        ),
    }
)
del edge_data, citing_lists

# %%
#
# Preprocess
#
# Find all opinion ids in the data (sorted, so paper_id follows opinion id)
opinion_set = np.unique(
    np.concatenate(
        [
            np.array(list(node_data.keys()), dtype=np.int64),
            edge_table["cited"].values,
            edge_table["citing"].values,
        ]
    )
)

#
# Construct the node table
#
# Assign unique consequtive ids starting from 0
node_table = pd.DataFrame({"opinion": opinion_set})
node_table["paper_id"] = np.arange(len(opinion_set))

# append the metadata to the node_table
_node_table = (
    pd.DataFrame.from_dict(node_data, orient="index")
    .reset_index()
    .rename(columns={"index": "opinion"})
)
del node_data
_node_table["opinion"] = _node_table["opinion"].astype(int)
node_table = pd.merge(node_table, _node_table, on="opinion", how="left")
del _node_table
# Keep id columns integer (not float) where some nodes lack metadata.
for col in ["cluster_id", "cap_id"]:
    if col in node_table:
        node_table[col] = node_table[col].astype("Int64")
node_table["date"] = pd.to_datetime(
    node_table["date"], errors="coerce"
)  # fixes some timestamp bugs
node_table["year"] = node_table["date"].dt.year
node_table["frac_year"] = (node_table["date"].dt.month - 1) / 12 + node_table[
    "date"
].dt.year

# %%
# Construct citation net
#
edge_table["citing"] = np.searchsorted(opinion_set, edge_table["citing"].values)
edge_table["cited"] = np.searchsorted(opinion_set, edge_table["cited"].values)

N = len(opinion_set)
net = sparse.csr_matrix(
    (
        np.ones(edge_table.shape[0]),
        (edge_table["citing"].values, edge_table["cited"].values),
    ),
    shape=(N, N),
)
# Construct the court hierarchy tree
edge_list = []
supreme = court_data[0][0]
edge_list += [{"venue": supreme, "parent": "", "depth": 0}]
for i in range(1, len(court_data)):
    appeal = court_data[i][0]
    district = court_data[i][1:]

    edge_list += [{"venue": appeal, "parent": supreme, "depth": 1}]
    for d in district:
        edge_list += [{"venue": d, "parent": appeal, "depth": 2}]
court_tree = pd.DataFrame(edge_list)

#
# Post-process
#
# Rename
node_table = node_table.rename(columns={"court": "venue", "opinion": "opinion_id"})

court_tree = court_tree.rename(columns={"depth": "venueType"})
court_tree["venueType"] = court_tree["venueType"].map(
    {0: "Supreme", 1: "Appeals", 2: "District"}
)
node_table = pd.merge(node_table, court_tree, on="venue", how="left")

# %%
# Save
sparse.save_npz(output_net_file, net)
node_table.to_csv(output_node_table_file, index=False)
court_tree.to_csv(output_court_table_file, index=False)

# %%
