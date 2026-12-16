{% macro tk_events(source_name, ad_table_name, campaign_table_name, adgroup_table_name, page_event_table_name, in_app_event_table_name) %}
{%- set page_event_names = [
    'complete_payment',
    'page_browse_view',
    'button_click',
    'online_consult',
    'user_registration',
    'product_details_page_browse',
    'web_event_add_to_cart',
    'on_web_order',
    'initiate_checkout',
    'add_billing',
    'page_event_search',
    'form',
    'download_start',
    'on_web_add_to_wishlist',
    'on_web_subscribe'
] -%}
{%- set in_app_event_names = [
    'real_time_app_install',
    'app_install',
    'registration',
    'purchase',
    'app_event_add_to_cart',
    'checkout',
    'view_content',
    'next_day_open',
    'add_payment_info',
    'add_to_wishlist',
    'launch_app',
    'complete_tutorial',
    'create_group',
    'join_group',
    'create_gamerole',
    'spend_credits',
    'achieve_level',
    'unlock_achievement',
    'sales_lead',
    'in_app_ad_click',
    'in_app_ad_impr',
    'loan_apply',
    'loan_credit',
    'loan_disbursement',
    'login',
    'ratings',
    'search',
    'start_trial',
    'subscribe'
] -%}
WITH
{{ tiktok.tk_ads(source_name=source_name, ad_table_name=ad_table_name, campaign_table_name=campaign_table_name, adgroup_table_name=adgroup_table_name) }},
page_events_raw AS (
  SELECT
    SAFE_CAST(JSON_VALUE(data, '$.ad_id') AS INT64) AS ad_id,
    SAFE_CAST(SUBSTR(JSON_VALUE(data, '$.stat_time_day'), 1, 10) AS DATE) AS date,
    {%- for event_name in page_event_names %}
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.{{ event_name }}') AS FLOAT64) AS INT64) AS {{ event_name }}{% if not loop.last %},{% endif %}
    {%- endfor %},
    ROW_NUMBER() OVER (
      PARTITION BY SAFE_CAST(JSON_VALUE(data, '$.ad_id') AS INT64),
                   SAFE_CAST(SUBSTR(JSON_VALUE(data, '$.stat_time_day'), 1, 10) AS DATE)
      ORDER BY _sdc_extracted_at DESC
    ) AS row_num
  FROM {{ source(source_name, page_event_table_name) }}
  QUALIFY row_num = 1
),
page_events AS (
  SELECT ad_id, date, event_name, conversions
  FROM page_events_raw
  UNPIVOT (conversions FOR event_name IN (
    {{ page_event_names | join(', ') }}
  ))
),
in_app_events_raw AS (
  SELECT
    SAFE_CAST(JSON_VALUE(data, '$.ad_id') AS INT64) AS ad_id,
    SAFE_CAST(SUBSTR(JSON_VALUE(data, '$.stat_time_day'), 1, 10) AS DATE) AS date,
    {%- for event_name in in_app_event_names %}
    SAFE_CAST(SAFE_CAST(JSON_VALUE(data, '$.{{ event_name }}') AS FLOAT64) AS INT64) AS {{ event_name }}{% if not loop.last %},{% endif %}
    {%- endfor %},
    ROW_NUMBER() OVER (
      PARTITION BY SAFE_CAST(JSON_VALUE(data, '$.ad_id') AS INT64),
                   SAFE_CAST(SUBSTR(JSON_VALUE(data, '$.stat_time_day'), 1, 10) AS DATE)
      ORDER BY _sdc_extracted_at DESC
    ) AS row_num
  FROM {{ source(source_name, in_app_event_table_name) }}
  QUALIFY row_num = 1
),
in_app_events AS (
  SELECT ad_id, date, event_name, conversions
  FROM in_app_events_raw
  UNPIVOT (conversions FOR event_name IN (
    {{ in_app_event_names | join(', ') }}
  ))
),
events AS (
  SELECT * FROM page_events
  UNION ALL
  SELECT * FROM in_app_events
),
final AS (
  SELECT
    events.date,
    events.event_name,
    events.conversions,
    COALESCE(ad_campaign.ad_id, CAST(events.ad_id AS STRING)) AS ad_id,
    ad_campaign.* EXCEPT(ad_id)
  FROM events
  LEFT JOIN ad_campaign
    ON events.ad_id = SAFE_CAST(ad_campaign.ad_id AS INT64)
  WHERE events.conversions != 0
)
SELECT * EXCEPT(date, ad_name),
    date AS date,
    ad_name,
    ad_name AS creative_name,
    'Tiktok' AS publisher,
    CASE
        WHEN ARRAY_LENGTH(SPLIT(campaign_name,'_'))>=4 AND SPLIT (campaign_name,'_')[OFFSET(3)] LIKE '%SOCIAL%'
        AND (
            lower(ad_name) LIKE '%vid%'
            OR lower(campaign_name) LIKE '%vid%'
            OR lower(adgroup_name) LIKE '%vid%'
        ) THEN 'Social Video'
        WHEN ARRAY_LENGTH(SPLIT(campaign_name,'_'))>=4 AND SPLIT (campaign_name,'_')[OFFSET(3)] LIKE '%SOCIAL%'
        AND (
            lower(ad_name) NOT LIKE '%vid%'
            AND lower(campaign_name) NOT LIKE '%vid%'
            AND lower(adgroup_name) NOT LIKE '%vid%'
        )
        THEN 'Social Display'
        ELSE 'Other'
    END AS media_format,
    REGEXP_EXTRACT(adgroup_name, r'PLATFORM_([^_]+)') AS audience_name,
   CASE WHEN ARRAY_LENGTH(SPLIT(ad_name, '_')) >= 8 THEN SPLIT(ad_name, '_')[SAFE_OFFSET(7)]
         ELSE ad_name END AS creative_descr,
    CASE WHEN ARRAY_LENGTH(SPLIT(ad_name, '_')) >= 7 THEN SPLIT(ad_name, '_')[SAFE_OFFSET(5)]
         ELSE 'Other' END AS ad_format_detail,
    CASE WHEN ARRAY_LENGTH(SPLIT(ad_name, '_')) >= 7 THEN SPLIT(ad_name, '_')[SAFE_OFFSET(6)]
         ELSE 'Other' END AS ad_format,
    CASE WHEN ARRAY_LENGTH(SPLIT(campaign_name,'_')) <=1 THEN 'Other'
        ELSE SPLIT(campaign_name,'_')[SAFE_OFFSET(1)] END AS campaign_descr
FROM final
{% endmacro %}
