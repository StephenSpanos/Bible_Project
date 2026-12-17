# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Ingest
# MAGIC Download sources, load bronze with Auto Loader, write the translations dimension.
# MAGIC Translation list lives here (`TRANSLATIONS`); later tasks read it from `silver.translations`.

# COMMAND ----------
# DBTITLE 1,Parameters
dbutils.widgets.text("catalog", "scripture_dev", "Catalog")
catalog = dbutils.widgets.get("catalog").strip()
assert catalog, "catalog widget is empty"

RAW_VOLUME = f"/Volumes/{catalog}/bronze/raw"
TRANSLATIONS_DIR = f"{RAW_VOLUME}/translations"
TOPICAL_DIR = f"{RAW_VOLUME}/topical"

SCROLLMAPPER = "https://raw.githubusercontent.com/scrollmapper/bible_databases/59b18c5af5845728c275d5b7178ad0d024172b1f/formats/csv"

# code -> metadata. language_style drives which stopwords apply ("early_modern" = thou/thee/hath era).
TRANSLATIONS = {
    "KJV":    {"url": f"{SCROLLMAPPER}/KJV.csv",    "name": "King James Version",              "year": 1611, "style": "early_modern", "philosophy": "word-for-word"},
    "ASV":    {"url": f"{SCROLLMAPPER}/ASV.csv",    "name": "American Standard Version",       "year": 1901, "style": "early_modern", "philosophy": "word-for-word"},
    "KJVPCE": {"url": f"{SCROLLMAPPER}/KJVPCE.csv", "name": "King James Version, Pure Cambridge Edition", "year": None, "style": "early_modern", "philosophy": "word-for-word"},
}
TOPICAL_URL = "https://raw.githubusercontent.com/christianpure/bible-data/main/topical-bible/topical-bible.csv"

print("Target catalog:", catalog)

# COMMAND ----------
# DBTITLE 1,Check schemas, create raw volume
existing = {r.databaseName for r in spark.sql(f"SHOW SCHEMAS IN {catalog}").collect()}
missing = {"bronze", "silver", "gold"} - existing
assert not missing, f"Missing schemas in {catalog}: {missing}. Run 'databricks bundle deploy' first."
print(f"All required schemas (bronze, silver, gold) present in {catalog}.")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.raw")

# COMMAND ----------
# DBTITLE 1,Download source files
import os
import requests

def land(dest, url):
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    if os.path.exists(dest) and os.path.getsize(dest) > 0:
        print(f"skip (exists): {dest}")
        return
    r = requests.get(url, timeout=60)
    r.raise_for_status()
    with open(dest, "wb") as f:
        f.write(r.content)
    print(f"downloaded {len(r.content):,} bytes -> {dest}")

for code, meta in TRANSLATIONS.items():
    land(f"{TRANSLATIONS_DIR}/{code}.csv", meta["url"])

land(f"{TOPICAL_DIR}/topical-bible.csv", TOPICAL_URL)

# COMMAND ----------
# DBTITLE 1,Patch known blank verses in KJVPCE source
# The scrollmapper KJVPCE.csv (pinned commit) has blank text for four verse-1 rows.
# Fill only rows whose text is blank, so this is safe to re-run. Text is standard KJV wording.
import pandas as pd

KJVPCE_FIXES = {
    ("Joshua", "15", "1"): "This then was the lot of the tribe of the children of Judah by their families; even to the border of Edom the wilderness of Zin southward was the uttermost part of the south coast.",
    ("Job", "7", "1"): "Is there not an appointed time to man upon earth? are not his days also like the days of an hireling?",
    ("Hosea", "8", "1"): "Set the trumpet to thy mouth. He shall come as an eagle against the house of the Lord, because they have transgressed my covenant, and trespassed against my law.",
    ("Romans", "8", "1"): "There is therefore now no condemnation to them which are in Christ Jesus, who walk not after the flesh, but after the Spirit.",
}
_p = f"{TRANSLATIONS_DIR}/KJVPCE.csv"
_df = pd.read_csv(_p, dtype=str, keep_default_na=False)
_changed = 0
for (b, c, v), t in KJVPCE_FIXES.items():
    m = (_df["Book"] == b) & (_df["Chapter"] == c) & (_df["Verse"] == v)
    assert m.sum() == 1, f"{b} {c}:{v} matched {m.sum()} rows"
    if _df.loc[m, "Text"].iloc[0].strip() == "":
        _df.loc[m, "Text"] = t
        _changed += 1
if _changed:
    _df.to_csv(_p, index=False)
print("KJVPCE verses patched:", _changed)

# COMMAND ----------
# DBTITLE 1,Bronze: load with Auto Loader
from pyspark.sql import functions as F

def ingest(source_dir, table, tag):
    """Incrementally load every CSV in source_dir into a bronze table."""
    stream = (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .option("cloudFiles.schemaLocation", f"{RAW_VOLUME}/_schema_{tag}")
        .load(source_dir)
        .withColumn("source_file", F.col("_metadata.file_path")))
    if tag == "translations":
        stream = stream.withColumn("translation", F.regexp_extract("source_file", r"([^/]+)\.csv$", 1))
    (stream.writeStream
        .option("checkpointLocation", f"{RAW_VOLUME}/_chk_{tag}")
        .trigger(availableNow=True)
        .toTable(f"{catalog}.bronze.{table}")
        .awaitTermination())

ingest(TRANSLATIONS_DIR, "translations_raw", "translations")
ingest(TOPICAL_DIR, "topical_bible_raw", "topical")

bronze_counts = {r["translation"]: r["count"] for r in
                 spark.table(f"{catalog}.bronze.translations_raw").groupBy("translation").count().collect()}
print("bronze rows per translation:", bronze_counts)
assert set(bronze_counts) == set(TRANSLATIONS), f"Expected {set(TRANSLATIONS)}, found {set(bronze_counts)}"
print("topical rows:", spark.table(f"{catalog}.bronze.topical_bible_raw").count())

# COMMAND ----------
# DBTITLE 1,Silver: translations dimension
trans_rows = [(code, m["name"], m["year"], m["style"], m["philosophy"]) for code, m in TRANSLATIONS.items()]
(spark.createDataFrame(trans_rows, "translation STRING, translation_name STRING, year INT, language_style STRING, philosophy STRING")
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.silver.translations"))
