# Databricks notebook source
dbutils.widgets.text("catalog", "scripture_dev")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------
verses = spark.table(f"{catalog}.silver.verses")

# Stopgap: treat rows with a null translation label as KJV until silver sets it.
# Once silver populates translation, change this to: "translation = 'KJV'"
kjv_verses = verses.where("translation = 'KJV' OR translation IS NULL").count()
books = spark.table(f"{catalog}.silver.books").count()
gold_books = spark.table(f"{catalog}.gold.book_stats").count()

print("kjv_verses actual:", kjv_verses)
print("books actual:", books)
print("gold book_stats actual:", gold_books)

checks = {
    "kjv_verses == 31103": kjv_verses == 31103,
    "books == 66": books == 66,
    "gold book_stats == 66": gold_books == 66,
}
for k, v in checks.items():
    print(k, "->", v)

ok = int(all(checks.values()))
dbutils.jobs.taskValues.set(key="checks_ok", value=ok)
print("checks_ok =", ok)