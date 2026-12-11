# Databricks notebook source
dbutils.widgets.text("catalog", "scripture_dev")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------
verses = spark.table(f"{catalog}.silver.verses")
if "translation" in verses.columns:
    verses = verses.where("translation = 'KJV'")

kjv_verses = verses.count()
books = spark.table(f"{catalog}.silver.books").count()
gold_books = spark.table(f"{catalog}.gold.book_stats").count()

checks = {
    "kjv_verses == 31102": kjv_verses == 31102,
    "books == 66": books == 66,
    "gold book_stats == 66": gold_books == 66,
}
for k, v in checks.items():
    print(k, "->", v)

ok = int(all(checks.values()))
dbutils.jobs.taskValues.set(key="checks_ok", value=ok)
print("checks_ok =", ok)