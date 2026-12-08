import numpy as np
import pandas as pd

SEED = 42
rng = np.random.default_rng(SEED)

SRC = "/data/0000679-261203113834103.csv"
cols = ["gbifID", "species", "genus", "family", "class",
        "decimalLatitude", "decimalLongitude", "year", "month",
        "individualCount", "basisOfRecord", "recordedBy"]

real = pd.read_csv(SRC, sep="\t", usecols=cols, low_memory=False)
print("real rows:", len(real))
parks = pd.read_csv("/data/parks.csv")

def nearest_park(lat, lon):
    # squared distance from every record to every park centre
    dlat = lat[:, None] - parks["lat"].values[None, :]
    dlon = (lon[:, None] - parks["lon"].values[None, :]) * np.cos(np.radians(35))
    return parks["park_id"].values[(dlat**2 + dlon**2).argmin(axis=1)]

template = real.dropna(subset=["species", "decimalLatitude", "decimalLongitude"]).copy()
print("usable template rows:", len(template))

template["park_id"] = nearest_park(template["decimalLatitude"].values,
                                   template["decimalLongitude"].values)
print(template["park_id"].value_counts())

names = rng.permutation(template["recordedBy"].dropna().unique())
obs_map = {n: f"OBS_{i:04d}" for i, n in enumerate(names, 1)}
template["observer_id"] = template["recordedBy"].map(obs_map).fillna("UNKNOWN")
template = template.drop(columns="recordedBy")
print("observers:", template["observer_id"].nunique())
print(template[["species", "park_id", "observer_id"]].head())
iucn = pd.read_csv("/data/iucn.csv")
template = template.merge(iucn, on="species", how="left")
template["iucn_category"] = template["iucn_category"].fillna("NE")

print(template["iucn_category"].value_counts())
found = template.loc[template["iucn_category"] != "NE", "species"].nunique()
print("threatened species found in template:", found, "of", len(iucn))
real_part = template[(template["year"] >= 2015) & (template["year"] <= 2025)
                     & template["month"].notna()].copy()
real_part["source"] = "real"
print("real rows kept (2015-2025):", len(real_part))

TARGET = 1_020_000
n_gen = TARGET - len(real_part)
print("rows to generate:", n_gen)

print(real_part["year"].value_counts().sort_index())
print(real_part["month"].value_counts().sort_index())
idx = rng.integers(0, len(real_part), n_gen)
gen = real_part.iloc[idx].copy().reset_index(drop=True)

gen["decimalLatitude"] = gen["decimalLatitude"] + rng.normal(0, 0.02, n_gen)
gen["decimalLongitude"] = gen["decimalLongitude"] + rng.normal(0, 0.02, n_gen)
gen["park_id"] = nearest_park(gen["decimalLatitude"].values, gen["decimalLongitude"].values)
gen["source"] = "generated"
gen["obs_id"] = [f"G{i:07d}" for i in range(1, n_gen + 1)]

real_part["obs_id"] = "R" + real_part["gbifID"].astype(str)

facts = pd.concat([real_part, gen], ignore_index=True)
facts["is_field_observation"] = facts["basisOfRecord"].isin(
    ["HUMAN_OBSERVATION", "MACHINE_OBSERVATION", "OBSERVATION"])

print("total rows:", len(facts))
print(facts["source"].value_counts())
print("memory MB:", round(facts.memory_usage(deep=True).sum() / 1e6))
# --- dimension files ---
species_dim = (facts[["species", "genus", "family", "class", "iucn_category"]]
               .drop_duplicates("species")
               .rename(columns={"class": "class_name"}))
species_dim.to_csv("/data/species.csv", index=False)

ids = sorted(facts["observer_id"].unique())
types = rng.choice(["ranger", "citizen_scientist", "researcher"],
                   size=len(ids), p=[0.15, 0.75, 0.10])
observers_dim = pd.DataFrame({"observer_id": ids, "observer_type": types})
observers_dim.loc[observers_dim["observer_id"] == "UNKNOWN", "observer_type"] = "unknown"
observers_dim.to_csv("/data/observers.csv", index=False)

# --- fact table with clean column names ---
out = facts.rename(columns={"decimalLatitude": "lat", "decimalLongitude": "lon",
                            "class": "class_name", "individualCount": "individual_count",
                            "basisOfRecord": "basis_of_record"})
out["year"] = out["year"].astype(int)
out["month"] = out["month"].astype(int)
out = out[["obs_id", "year", "month", "park_id", "species", "genus", "family",
           "class_name", "observer_id", "iucn_category", "individual_count",
           "basis_of_record", "is_field_observation", "lat", "lon", "source"]]
del facts, gen, real_part, template, real

# --- about 0.5 % dirty lines, added on purpose ---
n_dirty = int(0.005 * len(out))
idx = rng.choice(len(out), n_dirty, replace=False)
dirty = out.iloc[idx].copy().reset_index(drop=True)
dirty["obs_id"] = [f"D{i:06d}" for i in range(1, n_dirty + 1)]
dirty["source"] = "dirty"
kind = rng.integers(0, 3, n_dirty)
dirty.loc[kind == 0, "species"] = np.nan   # missing value
dirty.loc[kind == 1, "lat"] = 99.0         # impossible value
dirty.loc[kind == 2, "park_id"] = "P99"    # unknown key
print("dirty lines:", n_dirty, "by type:", np.bincount(kind))

out = pd.concat([out, dirty], ignore_index=True)
out = out.iloc[rng.permutation(len(out))]
out.to_csv("/data/observations.csv", index=False)

import os
for f in ["observations.csv", "species.csv", "observers.csv", "parks.csv", "iucn.csv"]:
    print(f, round(os.path.getsize("/data/" + f) / 1e6, 2), "MB")
print("lines in observations.csv (without header):", len(out))