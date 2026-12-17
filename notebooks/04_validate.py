# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Validate
# MAGIC Sets task value `checks_ok` (1 = all pass) for the `check_ok` condition task.

# COMMAND ----------
dbutils.widgets.text("catalog", "scripture_dev", "Catalog")
catalog = dbutils.widgets.get("catalog").strip()
assert catalog, "catalog widget is empty"
from pyspark.sql import functions as F

# COMMAND ----------
expected = {"KJV": 31102, "ASV": 31086, "KJVPCE": 31102}
# ASV (1901) omits 16 verses that appear in the KJV, so its expected count is 31,086:
# Matt 17:21, 18:11, 23:14; Mark 7:16, 9:44, 9:46, 11:26, 15:28;
# Luke 17:36, 23:17; John 5:4; Acts 8:37, 15:34, 24:7, 28:29; Rom 16:24.

verses = spark.table(f"{catalog}.silver.verses")
actual = {r["translation"]: r["n"] for r in verses.groupBy("translation").agg(F.count("*").alias("n")).collect()}
n_trans = spark.table(f"{catalog}.silver.translations").count()

books = spark.table(f"{catalog}.silver.books").count()
bs = spark.table(f"{catalog}.gold.book_stats")
bs_rows, bs_books = bs.count(), bs.select("book_name").distinct().count()
parallel = spark.table(f"{catalog}.gold.verse_parallel").count()
readability = spark.table(f"{catalog}.gold.translation_readability").count()
divergence = spark.table(f"{catalog}.gold.translation_divergence").count()

# one divergence row per verse per translation pair
per_verse = verses.groupBy("verse_id").agg(F.count("*").alias("n"))
expected_div = int(per_verse.selectExpr("sum(n * (n - 1) / 2)").first()[0])
expected_parallel = per_verse.count()

print("verses per translation actual:", actual)
print("books:", books, "| book_stats rows:", bs_rows, "distinct books:", bs_books)
print("verse_parallel:", parallel, "expected", expected_parallel)
print("translation_divergence:", divergence, "expected", expected_div)
print("translation_readability:", readability, "expected", n_trans)

checks = {f"{t} verses == {n}": actual.get(t) == n for t, n in expected.items()}
checks.update({
    "books == 66": books == 66,
    "book_stats distinct books == 66": bs_books == 66,
    "book_stats rows == 66 * translations": bs_rows == 66 * n_trans,
    "verse_parallel == distinct verse_ids": parallel == expected_parallel,
    "translation_divergence == expected pairs": divergence == expected_div,
    "translation_readability == translations": readability == n_trans,
    "no blank verse text": verses.where("text IS NULL OR trim(text) = ''").count() == 0,
})
for k, v in checks.items():
    print(k, "->", v)

ok = int(all(checks.values()))
dbutils.jobs.taskValues.set(key="checks_ok", value=ok)
print("checks_ok =", ok)
