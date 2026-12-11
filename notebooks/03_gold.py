# Databricks notebook source
dbutils.widgets.text("catalog", "scripture_dev")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.word_counts_by_book AS
SELECT book_order, book_name, testament, word, COUNT(*) AS word_count
FROM {catalog}.silver.words
WHERE NOT is_stopword
GROUP BY book_order, book_name, testament, word
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.word_counts_overall AS
SELECT word, COUNT(*) AS word_count, COUNT(DISTINCT book_name) AS books_appearing_in
FROM {catalog}.silver.words
WHERE NOT is_stopword
GROUP BY word
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.book_stats AS
SELECT v.book_order, v.book_name, v.testament,
       COUNT(DISTINCT v.chapter) AS chapters,
       COUNT(*) AS verses,
       SUM(size(split(trim(v.text), ' '))) AS total_words
FROM {catalog}.silver.verses v
GROUP BY v.book_order, v.book_name, v.testament
""")

# COMMAND ----------
spark.sql(f"COMMENT ON TABLE {catalog}.gold.word_counts_by_book IS 'Count of each non-stopword per book of the KJV Bible'")
spark.sql(f"COMMENT ON TABLE {catalog}.gold.word_counts_overall IS 'Count of each non-stopword across the whole KJV, with number of books it appears in'")
spark.sql(f"COMMENT ON TABLE {catalog}.gold.book_stats IS 'Chapters, verses and total words per KJV book'")

# COMMAND ----------
# SLOT: paste the cells that build gold.verse_parallel,
# gold.translation_divergence and gold.translation_readability here,
# changing any hardcoded catalog name to f"{catalog}.…".