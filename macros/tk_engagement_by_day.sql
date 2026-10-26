{% macro tk_engagement_by_day(source_name, table_name) %}
engagement_metrics AS (
  SELECT
    SAFE_CAST(JSON_VALUE(data, '$.ad_id') AS INT64) AS ad_id,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.clicks_on_music_disc') AS FLOAT64) AS INT64) AS clicks_on_music_disc,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.comments') AS FLOAT64) AS INT64) AS comments,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.follows') AS FLOAT64) AS INT64) AS follows,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.likes') AS FLOAT64) AS INT64) AS likes,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.profile_visits') AS FLOAT64) AS INT64) AS profile_visits,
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

{% macro tk_engagement_metrics_by_day(source_name, table_name) %}
{{ tk_engagement_by_day(source_name, table_name) }}
{% endmacro %}
