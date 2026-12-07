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
| Silver | `translations`, `books`, `book_aliases`, `verses`, `stopwords`, `words` | Cleaned data with `translation` as a column and a shared `verse_id` |
| Gold | `verse_parallel`, `translation_divergence`, `word_counts_by_book`, `word_counts_overall`, `book_stats`, `translation_readability` | Tables for analysis and Genie |

`verse_id` = `book_order * 1,000,000 + chapter * 1,000 + verse` (for example, John 3:16 = 43003016). It is the same in every translation, so translations can be joined verse by verse.

### Adding a translation

Add one entry to the `TRANSLATIONS` dictionary in the Parameters cell (URL, name, year, language style, philosophy) and re-run. Existing files are not downloaded again, and Auto Loader loads only the new file.

### Known data gaps

- **KJV:** complete, 31,102 verses.
- **ASV:** 16 verses have no text in the source and are left out of silver (31,086 verses). The ASV leaves them out of its main text because it follows older manuscripts: Matthew 17:21, 18:11, 23:14; Mark 7:16, 9:44, 9:46, 11:26, 15:28; Luke 17:36, 23:17; John 5:4; Acts 8:37, 15:34, 24:7, 28:29; Romans 16:24.
- **KJVPCE:** 4 verses have blank text in the source file and are left out of silver (31,098 verses): Joshua 15:1, Job 7:1, Hosea 8:1, Romans 8:1. The cause is unknown, and the rows have not been patched.

### Notes for Genie

Word-count and book-stats tables contain one set of rows per translation. Filter on `translation` (for example `translation = 'KJV'`), or counts will be multiplied.

### Not yet built

Cross references, topic-to-verse mapping, and the sermon tables (churches, sermons, transcript segments, scripture references).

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
[Bible Data from Christian Pure](https://github.com/christianpure/bible-data) by Christian Pure,
licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The set lists Bible subjects and the
verses on each, as references only, and is derived from the
[OpenBible.info](https://www.openbible.info/) Topical Bible. No changes were made to the source file before it was loaded
into the bronze layer. Later cleaning and aggregation happen in this project's silver and gold tables, and any results
built from it are this project's own work, not the original author's.

The file is downloaded from the repository's `main` branch (not a pinned commit), so its contents can change
between runs.

### Licenses

The code in this repository is licensed separately (see `LICENSE`). Source data keeps the licenses of its original authors.