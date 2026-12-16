Welcome to your new dbt project!

### Using the starter project

Try running the following commands:
- dbt run
- dbt test


### Resources:
- Learn more about dbt [in the docs](https://docs.getdbt.com/docs/introduction)
- Check out [Discourse](https://discourse.getdbt.com/) for commonly asked questions and answers
- Join the [chat](https://community.getdbt.com/) on Slack for live discussions and support
- Find [dbt events](https://events.getdbt.com) near you
- Check out [the blog](https://blog.getdbt.com/) for the latest news on dbt's development and best practices
# Impact-CI-tiktok_models

## v2.2.1: funnel and channel on events

`tk_events` adds `channel` from `together-internal.channel.publisher_channel`,
the same publisher join the dash table uses. `funnel` uses the dash rule:
an underscore-separated campaign-name token in `consideration`, `awareness`,
or `intent`, returned in uppercase, otherwise `OTHER`. A model can pass
`funnel_names`, `uppercase_funnel`, `funnel_else`, or `funnel_rule='contact'`.

## v2.2.0: separate event transformation

```yaml
packages:
  - git: https://github.com/Together-NZ/Impact-CI-tiktok_models.git
    revision: v2.2.1
```

`tk_events` is a separate model from the spend transformation. It unpivots
standard page and in-app event counts into one row per ad, day, and event,
and it derives publisher, media format, audience, creative, and campaign
description with the same rules as `tk_final_calculation`.

```sql
{{ config(materialized='table') }}

{{ tiktok.tk_events(
    source_name='tiktok_raw',
    ad_table_name='ads',
    campaign_table_name='campaigns',
    adgroup_table_name='ad_groups',
    page_event_table_name='ads_page_event_metrics_by_day',
    in_app_event_table_name='ads_in_app_event_metrics_by_day'
) }}
```

Declare both event tables on the TikTok raw source. Rows with a zero count
are dropped. Existing spend models are unchanged.

## v2.1.0: optional daily engagement metrics

```yaml
packages:
  - git: https://github.com/Together-NZ/Impact-CI-tiktok_models.git
    revision: v2.1.0
```

Declare `ads_engagement_metrics_by_day` in your TikTok raw source, then use:

```sql
WITH
{{ tiktok.tk_ads(source_name='tiktok_raw', ad_table_name='ads', campaign_table_name='campaigns', adgroup_table_name='ad_groups') }},
{{ tiktok.tk_basic_metrics_by_day(source_name='tiktok_raw', table_name='ads_basic_data_metrics_by_day') }},
{{ tiktok.tk_engagement_by_day(source_name='tiktok_raw', table_name='ads_engagement_metrics_by_day') }},
{{ tiktok.tk_video_metrics_by_day(source_name='tiktok_raw', table_name='ads_video_play_metrics_by_day') }},
{{ tiktok.tk_final_calculation(include_engagement=true) }}
```

The engagement output includes `likes`, `follows`, `comments`,
`clicks_on_music_disc`, and `profile_visits` as numeric counts. Basic, video,
and engagement reports retain the latest `_sdc_extracted_at` snapshot per
ad/day. Engagement joins start from basic metrics and preserve ads without an
engagement record. Those missing engagement values remain null.

Existing models can continue calling `tk_final_calculation()` without the
engagement CTE. `tk_engagement_metrics_by_day` is an alias for
`tk_engagement_by_day`.

### Validation

With Python dependencies `jinja2` and `google-cloud-bigquery` installed and
`gcloud auth login` completed, run fixture regressions without changing tables:

```bash
TIKTOK_TEST_PROJECT=your-gcp-project python tests/validate_engagement_bigquery.py
```

The fixtures cover latest-snapshot deduplication, multiple days for one ad,
base metrics without engagement, and compatibility with non-engagement models.
