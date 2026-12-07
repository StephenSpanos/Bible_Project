# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Load Bible to Gold (multi-translation)
# MAGIC **Bronze:** raw translations and topical index, loaded with Auto Loader.
# MAGIC **Silver:** clean tables with `translation` as a column and a translation-independent `verse_id`
# MAGIC (`book_order*1,000,000 + chapter*1,000 + verse`), plus dimension tables for translations, books and book aliases.
# MAGIC **Gold:** parallel verses, translation divergence, word counts, book stats and readability.
# MAGIC
# MAGIC - Target catalog comes from the `catalog` widget (`scripture_dev` by default).
# MAGIC - Schemas `bronze`, `silver`, `gold` must already exist (the bundle creates them).
# MAGIC - Safe to re-run: downloads are skipped if the file exists, Auto Loader skips files already loaded, silver and gold are rebuilt.
# MAGIC - To add a translation, add one entry to `TRANSLATIONS` in the Parameters cell and re-run.
# MAGIC - Not in this notebook yet: cross references, topic-to-verse mapping and the sermon tables.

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

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM scripture_dev.silver.translations

# COMMAND ----------

# DBTITLE 1,Silver: books and book aliases
OT = ["Genesis","Exodus","Leviticus","Numbers","Deuteronomy","Joshua","Judges","Ruth","1 Samuel","2 Samuel",
      "1 Kings","2 Kings","1 Chronicles","2 Chronicles","Ezra","Nehemiah","Esther","Job","Psalms","Proverbs",
      "Ecclesiastes","Song of Solomon","Isaiah","Jeremiah","Lamentations","Ezekiel","Daniel","Hosea","Joel","Amos",
      "Obadiah","Jonah","Micah","Nahum","Habakkuk","Zephaniah","Haggai","Zechariah","Malachi"]
NT = ["Matthew","Mark","Luke","John","Acts","Romans","1 Corinthians","2 Corinthians","Galatians","Ephesians",
      "Philippians","Colossians","1 Thessalonians","2 Thessalonians","1 Timothy","2 Timothy","Titus","Philemon",
      "Hebrews","James","1 Peter","2 Peter","1 John","2 John","3 John","Jude","Revelation"]

book_rows = [(i, name, "OT" if i <= len(OT) else "NT") for i, name in enumerate(OT + NT, start=1)]
assert len(book_rows) == 66

(spark.createDataFrame(book_rows, "book_order INT, book_name STRING, testament STRING")
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.silver.books"))

# Aliases used later to find citations in sermon transcripts.
SINGLE_ALIASES = {
    "Genesis": ["gen","ge","gn"], "Exodus": ["exod","exo","ex"], "Leviticus": ["lev","lv"],
    "Numbers": ["num","nu","nm","nb"], "Deuteronomy": ["deut","dt"], "Joshua": ["josh","jos"],
    "Judges": ["judg","jdg","jg"], "Ruth": ["ru","rth"], "Job": ["jb"],
    "Psalms": ["psalm","ps","psa","pslm"], "Proverbs": ["prov","pro","prv","pr"],
    "Ecclesiastes": ["eccles","eccl","ecc","ec","qoh"],
    "Song of Solomon": ["song of songs","song","sos","ss","canticles","cant"],
    "Isaiah": ["isa"], "Jeremiah": ["jer","je"], "Lamentations": ["lam"], "Ezekiel": ["ezek","eze","ezk"],
    "Daniel": ["dan","da","dn"], "Hosea": ["hos"], "Joel": ["joe","jl"], "Amos": [], "Obadiah": ["obad","ob"],
    "Jonah": ["jnh","jon"], "Micah": ["mic","mc"], "Nahum": ["nah"], "Habakkuk": ["hab","hb"],
    "Zephaniah": ["zeph","zep","zp"], "Haggai": ["hag","hg"], "Zechariah": ["zech","zec","zc"], "Malachi": ["mal","ml"],
    "Matthew": ["matt","mt"], "Mark": ["mrk","mar","mk","mr"], "Luke": ["luk","lk"], "John": ["jhn","jn"],
    "Acts": ["act"], "Romans": ["rom","ro","rm"], "Galatians": ["gal","ga"], "Ephesians": ["eph","ephes"],
    "Philippians": ["phil","php","pp"], "Colossians": ["col"], "Titus": ["tit"], "Philemon": ["philem","phm","pm"],
    "Hebrews": ["heb"], "James": ["jas","jm"], "Jude": ["jud","jd"],
    "Revelation": ["rev","revelations","revelation of john","the revelation"],
}
NUMBERED_BASES = {  # base name -> short forms; combined with number prefixes below
    "Samuel": ["samuel","sam","sa"], "Kings": ["kings","kgs","kg","ki"], "Chronicles": ["chronicles","chron","chr","ch"],
    "Corinthians": ["corinthians","cor","co"], "Thessalonians": ["thessalonians","thess","thes","th"],
    "Timothy": ["timothy","tim","ti"], "Peter": ["peter","pet","pe","pt"], "John": ["john","jn","jhn"],
}
PREFIXES = {1: ["1","1st","first","i"], 2: ["2","2nd","second","ii"], 3: ["3","3rd","third","iii"]}

alias_rows = set()
for _, name, _ in book_rows:
    alias_rows.add((name.lower(), name))
for name, aliases in SINGLE_ALIASES.items():
    for a in aliases:
        alias_rows.add((a, name))
for _, name, _ in book_rows:
    parts = name.split(" ", 1)
    if len(parts) == 2 and parts[0] in ("1", "2", "3") and parts[1] in NUMBERED_BASES:
        for prefix in PREFIXES[int(parts[0])]:
            for base in NUMBERED_BASES[parts[1]]:
                alias_rows.add((f"{prefix} {base}", name))
                alias_rows.add((f"{prefix}{base}", name))

(spark.createDataFrame(sorted(alias_rows), "alias STRING, book_name STRING")
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.silver.book_aliases"))
print("book aliases:", len(alias_rows))

# COMMAND ----------

q = "scripture_dev"

display(spark.sql(f"SELECT * FROM {q}.silver.books ORDER BY book_order"))

display(spark.sql(f"""
SELECT testament, COUNT(*) AS books
FROM {q}.silver.books
GROUP BY testament"""))

display(spark.sql(f"SELECT COUNT(*) AS aliases FROM {q}.silver.book_aliases"))

display(spark.sql(f"""
SELECT book_name, COUNT(*) AS aliases
FROM {q}.silver.book_aliases
GROUP BY book_name
ORDER BY aliases DESC"""))

display(spark.sql(f"""
SELECT alias FROM {q}.silver.book_aliases
WHERE book_name = '1 Corinthians'
ORDER BY alias"""))

display(spark.sql(f"""
SELECT alias, book_name FROM {q}.silver.book_aliases
WHERE alias IN ('rom', 'first corinthians', 'i john', 'song of songs', 'ps')"""))

# COMMAND ----------

# DBTITLE 1,Silver: verses (all translations)
# Normalise source names: "I John" -> "1 John", "Revelation of John" -> "Revelation"
name = F.trim(F.col("Book"))
name = F.regexp_replace(name, r"^III\s+", "3 ")
name = F.regexp_replace(name, r"^II\s+", "2 ")
name = F.regexp_replace(name, r"^I\s+", "1 ")
name = F.regexp_replace(name, r"^Revelation.*$", "Revelation")

books = spark.table(f"{catalog}.silver.books")

verses = (spark.table(f"{catalog}.bronze.translations_raw")
    .select("translation",
            name.alias("book_name"),
            F.col("Chapter").cast("int").alias("chapter"),
            F.col("Verse").cast("int").alias("verse"),
            F.trim(F.col("Text")).alias("text"))
    .where("book_name IS NOT NULL AND chapter IS NOT NULL AND verse IS NOT NULL AND text <> ''")
    .join(F.broadcast(books), "book_name", "inner")
    .withColumn("verse_id", (F.col("book_order") * 1000000 + F.col("chapter") * 1000 + F.col("verse")).cast("int"))
    .dropDuplicates(["translation", "verse_id"])
    .withColumn("word_count", F.size(F.split(F.col("text"), r"\s+")))
    .select("translation", "verse_id", "book_order", "book_name", "testament", "chapter", "verse", "text", "word_count"))

verses.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.silver.verses")

# COMMAND ----------

# DBTITLE 1,Check silver coverage per translation
silver_counts = {r["translation"]: (r["verses"], r["books"]) for r in
    spark.table(f"{catalog}.silver.verses").groupBy("translation")
         .agg(F.count("*").alias("verses"), F.countDistinct("book_name").alias("books")).collect()}

for code in TRANSLATIONS:
    v, b = silver_counts.get(code, (0, 0))
    print(f"{code:8} bronze={bronze_counts[code]:,}  silver={v:,}  dropped={bronze_counts[code] - v:,}  books={b}")
    assert b == 66, f"{code}: expected 66 books, found {b}"

assert silver_counts["KJV"][0] == bronze_counts["KJV"], "KJV rows were dropped between bronze and silver"

# Verse-numbering differences between translations show up here (verse_ids that exist in KJV but not in the other).
kjv_ids = spark.table(f"{catalog}.silver.verses").where("translation = 'KJV'").select("verse_id")
for code in TRANSLATIONS:
    if code == "KJV":
        continue
    ids = spark.table(f"{catalog}.silver.verses").where(F.col("translation") == code).select("verse_id")
    print(f"{code}: {kjv_ids.subtract(ids).count()} KJV verses missing, {ids.subtract(kjv_ids).count()} extra verses")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT k.book_name, k.chapter, k.verse, k.text AS kjv_text
# MAGIC FROM (SELECT * FROM scripture_dev.silver.verses WHERE translation = 'KJV') k
# MAGIC LEFT ANTI JOIN (SELECT verse_id FROM scripture_dev.silver.verses WHERE translation = 'ASV') a
# MAGIC   ON k.verse_id = a.verse_id
# MAGIC ORDER BY k.verse_id

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT translation, Book, Chapter, Verse, Text
# MAGIC FROM scripture_dev.bronze.translations_raw
# MAGIC WHERE translation IN ('ASV', 'KJVPCE')
# MAGIC   AND (Text IS NULL OR trim(Text) = '')

# COMMAND ----------

import re
path = "/Volumes/scripture_dev/bronze/raw/translations/KJVPCE.csv"
targets = [("Joshua","15","1"), ("Job","7","1"), ("Hosea","8","1"), ("Romans","8","1")]
with open(path, encoding="utf-8") as f:
    lines = f.read().split("\n")
for i, line in enumerate(lines):
    for book, ch, v in targets:
        if re.match(rf'^"?{book}"?,"?{ch}"?,"?{v}"?(,|$)', line):
            print(i, repr(line[:200]))
            print("   next:", repr(lines[i+1][:120]))

# COMMAND ----------

# DBTITLE 1,Silver: stopwords and words
COMMON_STOPWORDS = [
    "the","and","of","to","in","that","he","shall","for","i","his","a","they",
    "be","is","him","not","them","it","with","all","was","my","me","say",
    "have","their","said","as","by","but","from","are","which","were","this","will",
    "upon","on","at","an","or","had","then","so","if","do","we","you","her",
    "she","us","our","your","its","there","when","who","what","no","also","into","out","up",
]
EARLY_MODERN_STOPWORDS = ["thou","thy","thee","ye","hath","unto"]

stop_rows = [(w, "all") for w in COMMON_STOPWORDS] + [(w, "early_modern") for w in EARLY_MODERN_STOPWORDS]
assert len({w for w, _ in stop_rows}) == len(stop_rows), "a stopword is listed in two groups"
(spark.createDataFrame(stop_rows, "word STRING, applies_to STRING")
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.silver.stopwords"))

def normalise(col):
    c = F.lower(col)
    c = F.regexp_replace(c, r"['\u2019\u2018]", "")
    return F.regexp_replace(c, r"[^a-z\s]", " ")

styles = spark.table(f"{catalog}.silver.translations").select("translation", "language_style")
stopwords = spark.table(f"{catalog}.silver.stopwords").withColumnRenamed("word", "stop_word")

words = (spark.table(f"{catalog}.silver.verses")
    .select("translation", "verse_id", "book_order", "book_name", "testament", "chapter", "verse",
            F.posexplode(F.split(F.trim(normalise(F.col("text"))), r"\s+")).alias("word_position", "word"))
    .where("word <> ''")
    .join(F.broadcast(styles), "translation", "left")
    .join(F.broadcast(stopwords),
          (F.col("word") == F.col("stop_word")) &
          ((F.col("applies_to") == "all") | (F.col("applies_to") == F.col("language_style"))),
          "left")
    .withColumn("is_stopword", F.col("stop_word").isNotNull())
    .drop("stop_word", "applies_to", "language_style"))

words.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.silver.words")

# COMMAND ----------

# DBTITLE 1,Silver: topic_verse
# DBTITLE 1,Silver: topic_verses
OSIS_CODES = ["Gen","Exod","Lev","Num","Deut","Josh","Judg","Ruth","1Sam","2Sam","1Kgs","2Kgs","1Chr","2Chr",
    "Ezra","Neh","Esth","Job","Ps","Prov","Eccl","Song","Isa","Jer","Lam","Ezek","Dan","Hos","Joel","Amos",
    "Obad","Jonah","Mic","Nah","Hab","Zeph","Hag","Zech","Mal","Matt","Mark","Luke","John","Acts","Rom",
    "1Cor","2Cor","Gal","Eph","Phil","Col","1Thess","2Thess","1Tim","2Tim","Titus","Phlm","Heb","Jas",
    "1Pet","2Pet","1John","2John","3John","Jude","Rev"]
assert len(OSIS_CODES) == 66
osis_map = spark.createDataFrame(
    [(code, order) for order, code in enumerate(OSIS_CODES, start=1)], "osis_code STRING, book_order INT")

PAT = r"^([1-3]?[A-Za-z]+)\.(\d+)\.(\d+)$"

def parts(prefix):
    s = F.col(f"{prefix}_str")
    return (s.rlike(PAT),
            F.regexp_extract(s, PAT, 1),
            F.regexp_extract(s, PAT, 2).cast("int"),
            F.regexp_extract(s, PAT, 3).cast("int"))

split_osis = F.split("osis", "-")
raw = (spark.table(f"{catalog}.bronze.topical_bible_raw")
    .select("topic", "topic_key", "reference", "osis",
            F.col("openbible_score").try_cast("double").alias("score"))
    .withColumn("start_str", F.get(split_osis, F.lit(0)))
    .withColumn("end_str", F.coalesce(F.get(split_osis, F.lit(1)), F.get(split_osis, F.lit(0)))))

ok_s, code_s, ch_s, v_s = parts("start")
ok_e, code_e, ch_e, v_e = parts("end")
parsed = (raw
    .withColumn("ok", ok_s & ok_e)
    .withColumn("s_code", code_s).withColumn("s_ch", ch_s).withColumn("s_v", v_s)
    .withColumn("e_code", code_e).withColumn("e_ch", ch_e).withColumn("e_v", v_e))

bad = parsed.where("NOT ok OR ok IS NULL")
print("unparsed references:", bad.count())
display(bad.select("topic", "reference", "osis").limit(10))

good = (parsed.where("ok")
    .join(F.broadcast(osis_map.withColumnRenamed("osis_code", "s_code").withColumnRenamed("book_order", "s_book")), "s_code")
    .join(F.broadcast(osis_map.withColumnRenamed("osis_code", "e_code").withColumnRenamed("book_order", "e_book")), "e_code")
    .withColumn("start_id", (F.col("s_book") * 1000000 + F.col("s_ch") * 1000 + F.col("s_v")).cast("int"))
    .withColumn("end_id", (F.col("e_book") * 1000000 + F.col("e_ch") * 1000 + F.col("e_v")).cast("int"))
    .select("topic", "topic_key", "reference", "osis", "score", "start_id", "end_id"))
good.createOrReplaceTempView("topic_refs")
spark.table(f"{catalog}.silver.verses").where("translation = 'KJV'").select("verse_id").createOrReplaceTempView("kjv_ids")

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.silver.topic_verses AS
SELECT /*+ RANGE_JOIN(v, 1000) */
       r.topic, r.topic_key, v.verse_id, r.score, r.reference, r.osis, (r.start_id <> r.end_id) AS is_range
FROM topic_refs r JOIN kjv_ids v ON v.verse_id BETWEEN r.start_id AND r.end_id
""")

tv = spark.table(f"{catalog}.silver.topic_verses")
print("topic_verses rows:", tv.count(), "| topics:", tv.select("topic_key").distinct().count())
print("references with no KJV verse found:",
      spark.sql("SELECT COUNT(*) FROM topic_refs r WHERE NOT EXISTS (SELECT 1 FROM kjv_ids v WHERE v.verse_id BETWEEN r.start_id AND r.end_id)").collect()[0][0])
display(tv.where("topic_key = '10-commandments'").orderBy("verse_id").limit(10))

# COMMAND ----------

# DBTITLE 1,Gold: parallel verses
codes = list(TRANSLATIONS)
parallel = (spark.table(f"{catalog}.silver.verses")
    .groupBy("verse_id", "book_order", "book_name", "testament", "chapter", "verse")
    .pivot("translation", codes)
    .agg(F.first("text")))
parallel.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.gold.verse_parallel")

# COMMAND ----------

# DBTITLE 1,Gold: translation divergence
v = spark.table(f"{catalog}.silver.verses").withColumn(
    "token_set", F.array_distinct(F.split(F.trim(normalise(F.col("text"))), r"\s+")))
a = v.select("verse_id", "book_order", "book_name", "testament", "chapter", "verse",
             F.col("translation").alias("translation_a"), F.col("token_set").alias("tokens_a"))
b = v.select("verse_id", F.col("translation").alias("translation_b"), F.col("token_set").alias("tokens_b"))

divergence = (a.join(b, "verse_id")
    .where("translation_a < translation_b")
    .withColumn("shared_words", F.size(F.array_intersect("tokens_a", "tokens_b")))
    .withColumn("total_distinct_words", F.size(F.array_union("tokens_a", "tokens_b")))
    .withColumn("similarity", F.round(F.col("shared_words") / F.col("total_distinct_words"), 4))
    .withColumn("divergence", F.round(1 - F.col("similarity"), 4))
    .select("verse_id", "book_order", "book_name", "testament", "chapter", "verse",
            "translation_a", "translation_b", "shared_words", "total_distinct_words", "similarity", "divergence"))
divergence.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.gold.translation_divergence")

# COMMAND ----------

# DBTITLE 1,Gold: word counts, book stats, readability
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.word_counts_by_book AS
SELECT translation, book_order, book_name, testament, word, COUNT(*) AS word_count
FROM {catalog}.silver.words
WHERE NOT is_stopword
GROUP BY translation, book_order, book_name, testament, word
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.word_counts_overall AS
SELECT translation, word, COUNT(*) AS word_count, COUNT(DISTINCT book_name) AS books_appearing_in
FROM {catalog}.silver.words
WHERE NOT is_stopword
GROUP BY translation, word
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.book_stats AS
SELECT translation, book_order, book_name, testament,
       COUNT(DISTINCT chapter) AS chapters,
       COUNT(*) AS verses,
       SUM(word_count) AS total_words
FROM {catalog}.silver.verses
GROUP BY translation, book_order, book_name, testament
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.translation_readability AS
SELECT t.translation, t.translation_name, t.year, t.philosophy,
       COUNT(DISTINCT w.verse_id) AS verses,
       COUNT(*) AS total_words,
       COUNT(DISTINCT w.word) AS distinct_words,
       ROUND(COUNT(*) / COUNT(DISTINCT w.verse_id), 2) AS avg_words_per_verse,
       ROUND(AVG(LENGTH(w.word)), 3) AS avg_word_length
FROM {catalog}.silver.words w
JOIN {catalog}.silver.translations t ON w.translation = t.translation
GROUP BY t.translation, t.translation_name, t.year, t.philosophy
""")

# COMMAND ----------

# DBTITLE 1,Table descriptions for Genie
comments = {
    "silver.translations": "One row per Bible translation with name, year, language style and translation philosophy",
    "silver.books": "The 66 books of the Bible with canonical order and testament (OT or NT)",
    "silver.book_aliases": "Lowercase abbreviations and alternate names mapped to the canonical book name, used to find citations in sermons",
    "silver.verses": "One row per translation and verse. verse_id is translation-independent: book_order*1000000 + chapter*1000 + verse",
    "silver.stopwords": "Filler words to exclude from word counts. applies_to is all or early_modern (thou, thee, hath era translations)",
    "silver.words": "One row per word per verse per translation, with word position and a stopword flag",
    "gold.verse_parallel": "One row per verse with the text of each translation in its own column, for side by side comparison",
    "gold.translation_divergence": "For each verse and translation pair, word overlap similarity and divergence (0 = same words, 1 = no shared words)",
    "gold.word_counts_by_book": "Count of each non-stopword per book and translation. Filter translation, for example KJV",
    "gold.word_counts_overall": "Count of each non-stopword across the whole Bible per translation, with the number of books it appears in",
    "gold.book_stats": "Chapters, verses and total words per book and translation",
    "gold.translation_readability": "Per translation: total words, distinct words, average words per verse and average word length",
}
for table, text in comments.items():
    spark.sql(f"COMMENT ON TABLE {catalog}.{table} IS '{text}'")

# COMMAND ----------

# DBTITLE 1,Validate
display(spark.table(f"{catalog}.gold.translation_readability").orderBy("translation"))

display(spark.sql(f"""
SELECT translation_a, translation_b, ROUND(AVG(divergence), 4) AS avg_divergence, COUNT(*) AS verses
FROM {catalog}.gold.translation_divergence
GROUP BY translation_a, translation_b
ORDER BY avg_divergence DESC
"""))

display(spark.sql(f"""
SELECT book_name, chapter, verse, translation_a, translation_b, divergence
FROM {catalog}.gold.translation_divergence
ORDER BY divergence DESC
LIMIT 10
"""))