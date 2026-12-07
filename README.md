# Bible_Project


AI-powered Bible study app built on Databricks. A Databricks Asset Bundle (`scripture_platform`) deploys the catalogs' schemas, and a notebook loads Bible translations and a topical index into a bronze, silver and gold (medallion) layout for analysis, Genie and, later, sermon analysis.


## Project layout


| Path | Purpose |
|---|---|
| `databricks.yml` | Bundle definition, `catalog` variable, `dev` and `prod` targets |
| `resources/schemas.yml` | Defines the `bronze`, `silver` and `gold` schemas |
| `Load_Bible_to_Gold.py` | Notebook that downloads, loads and builds all Bible tables |


Targets map to catalogs: `dev` uses `scripture_dev` and `prod` uses `scripture_prod`.


## Bible data pipeline


The notebook loads into the target catalog (the `catalog` widget defaults to `scripture_dev`). The bundle creates the schemas (`databricks bundle deploy`), and the notebook creates the `bronze.raw` volume.


| Layer | Tables | Purpose |
|---|---|---|
| Bronze | `translations_raw`, `topical_bible_raw` | Raw CSVs loaded with Auto Loader; `translation` comes from the file name |
| Silver | `translations`, `books`, `book_aliases`, `verses`, `stopwords`, `words`, `topic_verses` | Cleaned data with `translation` as a column and a shared `verse_id` |
| Gold | `verse_parallel`, `translation_divergence`, `word_counts_by_book`, `word_counts_overall`, `book_stats`, `translation_readability` | Tables for analysis and Genie |


`verse_id` = `book_order * 1,000,000 + chapter * 1,000 + verse` (for example, John 3:16 = 43003016). It is the same in every translation, so translations can be joined verse by verse.


### Adding a translation


Add one entry to the `TRANSLATIONS` dictionary in the Parameters cell (URL, name, year, language style, philosophy) and re-run. Existing files are not downloaded again, and Auto Loader loads only the new file.


### Topic-to-verse mapping (`silver.topic_verses`)


Links each topic to individual verses, so topics can be joined to any translation by `verse_id`.

- OSIS references (for example `Exod.20.1-Exod.20.26`) are parsed using an explicit table of the 66 OSIS book codes.
- Ranges are expanded to one row per verse by `verse_id` order, including ranges that cross chapters. Verses are matched against the KJV.
- `openbible_score` is cast to a number. Invalid values become NULL.
- Columns: `topic`, `topic_key`, `verse_id`, `score`, `reference` (original citation), `osis`, `is_range`.
- Dev validation: all 79,134 references parsed, none unmatched, giving 235,478 verse rows across 6,699 topics.

A verse can appear more than once under a topic: once from a range citation and once from its own citation. A range's score is applied to every verse in it. For one score per topic and verse, take the maximum and use `is_range = false` to find direct citations.


### Known data gaps


- **KJV:** complete, 31,102 verses.
- **ASV:** 16 verses have no text in the source and are left out of silver (31,086 verses). The ASV leaves them out of its main text because it follows older manuscripts: Matthew 17:21, 18:11, 23:14; Mark 7:16, 9:44, 9:46, 11:26, 15:28; Luke 17:36, 23:17; John 5:4; Acts 8:37, 15:34, 24:7, 28:29; Romans 16:24.
- **KJVPCE:** 4 verses have blank text in the source file and are left out of silver (31,098 verses): Joshua 15:1, Job 7:1, Hosea 8:1, Romans 8:1. The cause is unknown, and the rows have not been patched.
- **Topical data:** the source's `christianpure_page` field is not carried into silver.


### Notes for Genie


Word-count and book-stats tables contain one set of rows per translation. Filter on `translation` (for example `translation = 'KJV'`), or counts will be multiplied.

`silver.topic_verses` can return several rows for the same topic and verse (see above). Take the maximum `score` per `topic_key` and `verse_id` when ranking.


### Not yet built


A gold topic table (one row per topic and verse), cross references, and the sermon tables (churches, sermons, transcript segments, scripture references).


## Data sources and attribution


This project uses publicly available Bible data. Thank you to the maintainers of both sources.


### Bible texts


The King James Version (KJV), American Standard Version (ASV) and King James Version Pure Cambridge Edition (KJVPCE) texts come from the
[scrollmapper/bible_databases](https://github.com/scrollmapper/bible_databases) repository,
which is released under the MIT License. Files are downloaded from a pinned commit
(`59b18c5af5845728c275d5b7178ad0d024172b1f`) so results are repeatable.
Each translation carries its own license information in that repository's `translations` table.
That license information has not yet been reviewed for these three translations. Review it before redistributing
any translation text.


### Topical Bible


Topical Bible data (`topical-bible.csv`) from
[Bible Data from Christian Pure](https://github.com/christianpure/bible-data)