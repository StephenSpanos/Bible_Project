### Topical Bible


Topical Bible data (`topical-bible.csv`) from
[Bible Data from Christian Pure](https://github.com/christianpure/bible-data) by Christian Pure,
licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The set lists Bible subjects and the
verses on each, as references only, and is derived from the
[OpenBible.info](https://www.openbible.info/) Topical Bible. No changes were made to the source file before it was loaded
into the bronze layer.

**Changes made in this project (CC BY 4.0 requires saying so):** in `silver.topic_verses`, references are parsed from
OSIS format, ranges are expanded to one row per verse, scores are converted to numbers, and the `christianpure_page`
column is dropped. Later aggregation happens in the gold tables. Anything built from this data is this project's own
work and is not endorsed by Christian Pure or OpenBible.info.

Suggested citation: Christian Pure. *Bible Data from Christian Pure*. Zenodo, [doi:10.5281/zenodo.24396556](https://doi.org/10.5281/zenodo.24396556).

The file is downloaded from the repository's `main` branch (not a pinned commit), so its contents can change
between runs. Record the source version you loaded when you run the pipeline.


### Licenses


The code in this repository is licensed separately (see `LICENSE`). Source data keeps the licenses of its original authors.