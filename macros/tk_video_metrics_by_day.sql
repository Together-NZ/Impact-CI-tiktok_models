{% macro tk_video_metrics_by_day(source_name, table_name) %}
ad_video AS (
  SELECT 
    SAFE_CAST(JSON_VALUE(data, '$.ad_id') AS INT64) AS ad_id,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.video_views_p25') AS FLOAT64) AS INT64) AS video_25_completion,   
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.video_views_p50') AS FLOAT64) AS INT64) AS video_50_completion,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.video_views_p75') AS FLOAT64) AS INT64) AS video_75_completion,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.video_views_p100') AS FLOAT64) AS INT64) AS video_100_completion,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.video_play_actions') AS FLOAT64) AS INT64) AS video_play,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, "$.video_watched_2s") AS FLOAT64) AS INT64) AS video_views,
    SAFE_CAST(SUBSTR(JSON_VALUE(data, '$.stat_time_day'), 1, 10) AS DATE) AS date,
    ROW_NUMBER() OVER (
      PARTITION BY SAFE_CAST(JSON_VALUE(data, '$.ad_id') AS INT64),
                   SAFE_CAST(SUBSTR(JSON_VALUE(data, '$.stat_time_day'), 1, 10) AS DATE)
      ORDER BY _sdc_extracted_at DESC
    ) AS row_num
  FROM {{ source(source_name, table_name) }}
  QUALIFY row_num = 1
)
{% endmacro %}