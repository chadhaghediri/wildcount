# WildCount design notes

- Grain: one observation of one species at one place and date.
- Pipeline: ingest (generate_data.py, hdfs put) -> store (HDFS raw/clean/gold) -> process (Spark ELT and KPIs, MapReduce check) -> serve (gold Parquet via WebHDFS) -> visualise (Streamlit, two roles).
- Figures: pipeline.png (five stages with AWS and Azure equivalents), wireframes.png (sketch of the Analytics and Governance pages).
- Security rule: exact locations of threatened species are not in the gold tables (grid rounded to 0.1 degree); observer names are replaced by pseudonyms before ingestion.
