# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Silver
# MAGIC Books, aliases, verses (all translations), stopwords, words, topic_verses.

# COMMAND ----------

dbutils.widgets.text("catalog", "scripture_dev", "Catalog")
catalog = dbutils.widgets.get("catalog").strip()
assert catalog, "catalog widget is empty"
from pyspark.sql import functions as F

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
            F.trim(F.regexp_replace(F.trim(F.col("Text")), r"^\u00b6\s*", "")).alias("text"))
    .where("book_name IS NOT NULL AND chapter IS NOT NULL AND verse IS NOT NULL AND text <> ''")
    .join(F.broadcast(books), "book_name", "inner")
    .withColumn("verse_id", (F.col("book_order") * 1000000 + F.col("chapter") * 1000 + F.col("verse")).cast("int"))
    .dropDuplicates(["translation", "verse_id"])
    .withColumn("word_count", F.size(F.split(F.col("text"), r"\s+")))
    .select("translation", "verse_id", "book_order", "book_name", "testament", "chapter", "verse", "text", "word_count"))

verses.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.silver.verses")

# COMMAND ----------

# DBTITLE 1,Check silver coverage per translation
bronze_counts = {r["translation"]: r["count"] for r in
                 spark.table(f"{catalog}.bronze.translations_raw").groupBy("translation").count().collect()}
codes = [r["translation"] for r in spark.table(f"{catalog}.silver.translations").collect()]


silver_counts = {r["translation"]: (r["verses"], r["books"]) for r in
    spark.table(f"{catalog}.silver.verses").groupBy("translation")
         .agg(F.count("*").alias("verses"), F.countDistinct("book_name").alias("books")).collect()}

for code in codes:
    v, b = silver_counts.get(code, (0, 0))
    print(f"{code:8} bronze={bronze_counts[code]:,}  silver={v:,}  dropped={bronze_counts[code] - v:,}  books={b}")
    assert b == 66, f"{code}: expected 66 books, found {b}"

assert silver_counts["KJV"][0] == bronze_counts["KJV"], "KJV rows were dropped between bronze and silver"

# Verse-numbering differences between translations show up here (verse_ids that exist in KJV but not in the other).
kjv_ids = spark.table(f"{catalog}.silver.verses").where("translation = 'KJV'").select("verse_id")
for code in codes:
    if code == "KJV":
        continue
    ids = spark.table(f"{catalog}.silver.verses").where(F.col("translation") == code).select("verse_id")
    print(f"{code}: {kjv_ids.subtract(ids).count()} KJV verses missing, {ids.subtract(kjv_ids).count()} extra verses")

# COMMAND ----------

# DBTITLE 1,Silver: stopwords and words
COMMON_STOPWORDS = [
    "the","and","of","to","in","that","he","shall","for","i","his","a","they",
    "be","is","him","not","them","it","with","all","was","my","me","say",
    "have","their","said","as","by","but","from","are","which","were","this","will",
    "upon","on","at","an","or","had","then","so","if","do","we","you","her",
    "she","us","our","your","its","there","when","who","what","no","also","into","out","up",
]
EARLY_MODERN_STOPWORDS = ["thou","thy","thee","ye","hath","unto","shalt","hast","doth","wilt","art","o","yea"]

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
