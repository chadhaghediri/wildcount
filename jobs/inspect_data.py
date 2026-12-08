import pandas as pd

df = pd.read_csv("/data/0000679-261203113834103.csv", sep="\t",
                 usecols=["species", "year", "decimalLatitude", "decimalLongitude", "recordedBy"],
                 low_memory=False)
print("rows:", len(df))
print(df.isna().sum())
print(df["year"].describe())
print("species:", df["species"].nunique())
print("observers:", df["recordedBy"].nunique())