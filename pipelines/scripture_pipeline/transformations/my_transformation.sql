CREATE OR REFRESH STREAMING TABLE scripture.bronze.sermons_raw
COMMENT 'Raw sermon JSON files, one per sermon, as landed in the volume'
AS SELECT *,
  _metadata.file_path AS source_file,
  current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/scripture/bronze/raw/sermons/',
  format => 'json',
  multiLine => true
);

CREATE OR REFRESH STREAMING TABLE scripture.silver.sermons (
  CONSTRAINT valid_id      EXPECT (video_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_date    EXPECT (sermon_date IS NOT NULL),
  CONSTRAINT has_text      EXPECT (length(transcript) > 1000)
)
COMMENT 'One row per sermon with cleaned transcript'
AS SELECT
  video_id,
  title,
  pastor,
  to_date(sermon_date) AS sermon_date,
  youtube_url,
  trim(regexp_replace(raw_transcript, '\\s+', ' ')) AS transcript,
  size(split(trim(raw_transcript), '\\s+')) AS word_count,
  ingested_at
FROM STREAM(scripture.bronze.sermons_raw);