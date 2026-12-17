# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Gold
# MAGIC Parallel verses, divergence, word counts, book stats, readability, table comments.

# COMMAND ----------
dbutils.widgets.text("catalog", "scripture_dev", "Catalog")
catalog = dbutils.widgets.get("catalog").strip()
assert catalog, "catalog widget is empty"
from pyspark.sql import functions as F

def normalise(col):
    c = F.lower(col)
    c = F.regexp_replace(c, r"['\u2019\u2018]", "")
    return F.regexp_replace(c, r"[^a-z\s]", " ")

# COMMAND ----------
# DBTITLE 1,Gold: parallel verses
codes = [r["translation"] for r in spark.table(f"{catalog}.silver.translations").orderBy("translation").collect()]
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
