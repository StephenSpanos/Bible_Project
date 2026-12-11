# Databricks notebook source
dbutils.widgets.text("catalog", "scripture_dev")
catalog = dbutils.widgets.get("catalog")
raw = f"/Volumes/{catalog}/bronze/raw"

# COMMAND ----------
for s in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{s}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.raw")

# COMMAND ----------
import os, requests

BASE = "https://raw.githubusercontent.com/scrollmapper/bible_databases/59b18c5af5845728c275d5b7178ad0d024172b1f/formats/csv"

def download(url, dest):
    r = requests.get(url, timeout=60)
    r.raise_for_status()
    with open(dest, "wb") as f:
        f.write(r.content)
    print(dest, len(r.content), "bytes")

download(f"{BASE}/KJV.csv", f"{raw}/KJV.csv")
download("https://raw.githubusercontent.com/christianpure/bible-data/main/topical-bible/topical-bible.csv",
         f"{raw}/topical-bible.csv")

os.makedirs(f"{raw}/translations", exist_ok=True)
for name in ["ASV", "KJVPCE"]:
    download(f"{BASE}/{name}.csv", f"{raw}/translations/{name}.csv")

# COMMAND ----------
spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog}.bronze.topical_bible_raw")
spark.sql(f"""
COPY INTO {catalog}.bronze.topical_bible_raw
FROM '{raw}/topical-bible.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true', 'multiLine' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true')
""")

spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog}.bronze.kjv_raw")
spark.sql(f"""
COPY INTO {catalog}.bronze.kjv_raw
FROM '{raw}/KJV.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true', 'multiLine' = 'true', 'escape' = '"')
COPY_OPTIONS ('mergeSchema' = 'true')
""")

# COMMAND ----------
from pyspark.sql.functions import col, regexp_extract

q = (spark.readStream
     .format("cloudFiles")
     .option("cloudFiles.format", "csv")
     .option("header", "true")
     .option("multiLine", "true")
     .option("escape", '"')
     .option("cloudFiles.schemaLocation", f"{raw}/_schema_translations")
     .load(f"{raw}/translations/")
     .withColumn("translation", regexp_extract(col("_metadata.file_path"), r"([^/]+)\.csv$", 1))
     .writeStream
     .option("checkpointLocation", f"{raw}/_chk_translations")
     .trigger(availableNow=True)
     .toTable(f"{catalog}.bronze.translations_raw"))
q.awaitTermination()

# COMMAND ----------
# SLOT: paste any other bronze cells from your current notebook here
# (extra translations, sermon landing tables, and so on).