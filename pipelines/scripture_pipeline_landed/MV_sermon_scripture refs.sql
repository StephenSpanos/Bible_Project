CREATE OR REFRESH MATERIALIZED VIEW scripture.gold.sermon_scripture_refs
COMMENT 'Scripture references in sermon transcripts, ranges expanded to one row per verse, matched to KJV'
AS
WITH pat AS (
  SELECT r'(?i)(?:([123]|First|Second|Third|1st|2nd|3rd)\s+)?([A-Z][a-z]+(?:\s+of\s+[A-Z][a-z]+)?)\s+(?:chapter\s+)?(\d{1,3})(?:\s*:\s*(?:es\s+)?|\s+(?:verses?\s+)?)(\d{1,3})(?:\s*(?:-|–|to|through)\s*(\d{1,3}))?' AS p
),
found AS (
  SELECT s.video_id, s.title, s.pastor, s.sermon_date, pat.p,
         explode(regexp_extract_all(s.transcript, pat.p, 0)) AS ref_text
  FROM (
    SELECT video_id,
           sermon_title AS title,
           speaker      AS pastor,
           sermon_date,
           transcript
    FROM scripture.silver.sermons_landing_clean
  ) s CROSS JOIN pat
),
parsed AS (
  SELECT video_id, title, pastor, sermon_date, ref_text,
    lower(regexp_extract(ref_text, p, 1)) AS num,
    initcap(regexp_extract(ref_text, p, 2)) AS book,
    CAST(regexp_extract(ref_text, p, 3) AS INT) AS chapter,
    CAST(regexp_extract(ref_text, p, 4) AS INT) AS verse_start,
    CAST(NULLIF(regexp_extract(ref_text, p, 5), '') AS INT) AS verse_end
  FROM found
),
normalized AS (
  SELECT *,
    trim(concat_ws(' ',
      CASE WHEN num IN ('1','first','1st') THEN '1'
           WHEN num IN ('2','second','2nd') THEN '2'
           WHEN num IN ('3','third','3rd') THEN '3' END,
      CASE book WHEN 'Psalm' THEN 'Psalms'
                WHEN 'Revelations' THEN 'Revelation'
                WHEN 'Song Of Songs' THEN 'Song of Solomon'
                WHEN 'Song Of Solomon' THEN 'Song of Solomon'
                ELSE book END)) AS book_name,
    CASE WHEN verse_end BETWEEN verse_start AND verse_start + 50
         THEN verse_end ELSE verse_start END AS verse_stop
  FROM parsed
),
expanded AS (
  SELECT *, explode(sequence(verse_start, verse_stop)) AS verse
  FROM normalized
)
SELECT e.video_id, e.title, e.pastor, e.sermon_date, e.ref_text,
       v.book_order, v.book_name, v.testament, v.chapter, v.verse, v.text AS kjv_text
FROM expanded e
JOIN scripture.silver.verses v
  ON lower(e.book_name) = lower(v.book_name) AND e.chapter = v.chapter AND e.verse = v.verse;