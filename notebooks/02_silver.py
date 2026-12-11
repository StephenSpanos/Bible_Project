# Databricks notebook source
dbutils.widgets.text("catalog", "scripture_dev")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.silver.books AS
SELECT * FROM VALUES
 (1,'Genesis','OT'),(2,'Exodus','OT'),(3,'Leviticus','OT'),(4,'Numbers','OT'),(5,'Deuteronomy','OT'),
 (6,'Joshua','OT'),(7,'Judges','OT'),(8,'Ruth','OT'),(9,'1 Samuel','OT'),(10,'2 Samuel','OT'),
 (11,'1 Kings','OT'),(12,'2 Kings','OT'),(13,'1 Chronicles','OT'),(14,'2 Chronicles','OT'),(15,'Ezra','OT'),
 (16,'Nehemiah','OT'),(17,'Esther','OT'),(18,'Job','OT'),(19,'Psalms','OT'),(20,'Proverbs','OT'),
 (21,'Ecclesiastes','OT'),(22,'Song of Solomon','OT'),(23,'Isaiah','OT'),(24,'Jeremiah','OT'),(25,'Lamentations','OT'),
 (26,'Ezekiel','OT'),(27,'Daniel','OT'),(28,'Hosea','OT'),(29,'Joel','OT'),(30,'Amos','OT'),
 (31,'Obadiah','OT'),(32,'Jonah','OT'),(33,'Micah','OT'),(34,'Nahum','OT'),(35,'Habakkuk','OT'),
 (36,'Zephaniah','OT'),(37,'Haggai','OT'),(38,'Zechariah','OT'),(39,'Malachi','OT'),
 (40,'Matthew','NT'),(41,'Mark','NT'),(42,'Luke','NT'),(43,'John','NT'),(44,'Acts','NT'),
 (45,'Romans','NT'),(46,'1 Corinthians','NT'),(47,'2 Corinthians','NT'),(48,'Galatians','NT'),(49,'Ephesians','NT'),
 (50,'Philippians','NT'),(51,'Colossians','NT'),(52,'1 Thessalonians','NT'),(53,'2 Thessalonians','NT'),(54,'1 Timothy','NT'),
 (55,'2 Timothy','NT'),(56,'Titus','NT'),(57,'Philemon','NT'),(58,'Hebrews','NT'),(59,'James','NT'),
 (60,'1 Peter','NT'),(61,'2 Peter','NT'),(62,'1 John','NT'),(63,'2 John','NT'),(64,'3 John','NT'),
 (65,'Jude','NT'),(66,'Revelation','NT')
AS t(book_order, book_name, testament)
""")

# COMMAND ----------
from pyspark.sql import functions as F

books = spark.table(f"{catalog}.silver.books")

name = F.trim(F.col("Book"))
name = F.regexp_replace(name, r"^III\s+", "3 ")
name = F.regexp_replace(name, r"^II\s+", "2 ")
name = F.regexp_replace(name, r"^I\s+", "1 ")
name = F.regexp_replace(name, r"^Revelation.*$", "Revelation")

verses = (spark.table(f"{catalog}.bronze.kjv_raw")
  .select(name.alias("book_name"),
          F.col("Chapter").alias("chapter"),
          F.col("Verse").alias("verse"),
          F.trim(F.col("Text")).alias("text"))
  .where("book_name IS NOT NULL AND chapter IS NOT NULL AND verse IS NOT NULL AND text <> ''")
  .dropDuplicates(["book_name", "chapter", "verse"])
  .join(F.broadcast(books), "book_name", "inner")
  .select("book_order", "book_name", "testament", "chapter", "verse", "text"))

verses.write.mode("overwrite").saveAsTable(f"{catalog}.silver.verses")
print("verses:", verses.count())

# COMMAND ----------
stopwords = [
    "the","and","of","to","in","that","he","shall","unto","for","i","his","a","they",
    "be","is","him","not","them","it","with","all","thou","thy","was","my","me","say",
    "ye","have","their","said","as","by","but","from","are","which","were","this","will",
    "thee","upon","on","at","an","or","had","hath","then","so","if","do","we","you","her",
    "she","us","our","your","its","there","when","who","what","no","also","into","out","up"
]

clean = F.lower(F.col("text"))
clean = F.regexp_replace(clean, r"['\u2019\u2018]", "")
clean = F.regexp_replace(clean, r"[^a-z\s]", " ")

words = (spark.table(f"{catalog}.silver.verses")
  .select("book_order", "book_name", "testament", "chapter", "verse",
          F.posexplode(F.split(F.trim(clean), r"\s+")).alias("word_position", "word"))
  .where("word <> ''")
  .withColumn("is_stopword", F.col("word").isin(stopwords)))

words.write.mode("overwrite").saveAsTable(f"{catalog}.silver.words")
print("words:", words.count())

# COMMAND ----------
# SLOT: paste your multi-translation silver cells here
# (the version of silver.verses with a translation column, and silver.topic_verses).
# If you do, delete the single-translation silver.verses cell above to avoid
# two cells writing the same table.