{% macro tk_basic_metrics_by_day(source_name, table_name) %}
ad_data AS (
  SELECT 
    SAFE_CAST(JSON_VALUE(data, '$.ad_id') AS INT64) AS ad_id,
    SAFE_CAST(JSON_VALUE(data,'$.spend') AS FLOAT64) AS media_cost,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.impressions') AS FLOAT64) AS INT64) AS impressions,
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.clicks') AS FLOAT64) AS INT64) AS clicks,
    SAFE_CAST(SUBSTR(JSON_VALUE(data, '$.stat_time_day'), 1, 10) AS DATE) AS date,
    SAFE_CAST(JSON_VALUE(data,'$.result') AS INT64 ) AS result,
    ROW_NUMBER() OVER (
      PARTITION BY SAFE_CAST(JSON_VALUE(data, '$.ad_id') AS INT64),
                   SAFE_CAST(SUBSTR(JSON_VALUE(data, '$.stat_time_day'), 1, 10) AS DATE)
      ORDER BY _sdc_extracted_at DESC
    ) AS row_num
  FROM {{ source(source_name, table_name) }}
  QUALIFY row_num = 1
)
{% endmacro %}
