{% macro tk_final_calculation(include_engagement=false) %}
ad_stat_id AS (
SELECT
  SUM(ad.clicks) AS clicks,
  SUM(ad.media_cost) as media_cost,
  SUM(ad.impressions) AS impressions,
  SUM(ad.result) as conversions,
  SUM(ad_v.video_25_completion) as video_25_completion,
  SUM(ad_v.video_50_completion) as video_50_completion,
  SUM(ad_v.video_75_completion) as video_75_completion,
  SUM(ad_v.video_100_completion) as video_completion,
  SUM(ad_v.video_play) as video_play,
  SUM(ad_v.video_views) as video_views,
  ad.ad_id as ad_id,
  ad.date
FROM ad_data as ad LEFT JOIN ad_video as ad_v on ad.ad_id = ad_v.ad_id
AND ad.date = ad_v.date
GROUP BY date, ad_id),
{% if include_engagement %}
engagement_stat AS (
  SELECT ad_stat.*,
         engagement.follows,
         engagement.comments,
         engagement.clicks_on_music_disc,
         engagement.likes,
         engagement.profile_visits
  FROM ad_stat_id AS ad_stat
  LEFT JOIN engagement_metrics AS engagement
    ON ad_stat.ad_id = engagement.ad_id AND ad_stat.date = engagement.date
),
{% endif %}
final AS (
  SELECT facts.* EXCEPT(ad_id),
         COALESCE(ad_campaign.ad_id, CAST(facts.ad_id AS STRING)) AS ad_id,
         ad_campaign.* EXCEPT(ad_id)
  FROM {{ 'engagement_stat' if include_engagement else 'ad_stat_id' }} AS facts
  LEFT JOIN ad_campaign
    ON facts.ad_id = SAFE_CAST(ad_campaign.ad_id AS INT64)
)
SELECT  * EXCEPT(date,ad_name), date AS date,
ad_name as creative_name,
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

FROM
    final

{% endmacro %}
