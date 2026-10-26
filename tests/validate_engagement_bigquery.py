from pathlib import Path
import subprocess,json,datetime,jinja2
from google.cloud import bigquery
from google.oauth2.credentials import Credentials
import os
ROOT=Path(__file__).resolve().parents[1]
MACROS=ROOT/'macros'
MODEL_TEXT="""WITH
{{ tiktok.tk_ads(source_name='tiktok_raw', ad_table_name='ads', campaign_table_name='campaigns', adgroup_table_name='ad_groups') }},
{{ tiktok.tk_basic_metrics_by_day(source_name='tiktok_raw', table_name='ads_basic_data_metrics_by_day') }},
{{ tiktok.tk_engagement_by_day(source_name='tiktok_raw', table_name='ads_engagement_metrics_by_day') }},
{{ tiktok.tk_video_metrics_by_day(source_name='tiktok_raw', table_name='ads_video_play_metrics_by_day') }},
{{ tiktok.tk_final_calculation(include_engagement=true) }}
"""
def render(source,model=None):
 env=jinja2.Environment(undefined=jinja2.StrictUndefined)
 module=env.from_string('\n'.join(p.read_text() for p in sorted(MACROS.glob('*.sql')))).make_module({'source':source})
 return env.from_string(model or MODEL_TEXT).render(tiktok=module,config=lambda **kw:'')
token=subprocess.check_output(['gcloud','auth','print-access-token'],text=True,stderr=subprocess.PIPE).strip()
client=bigquery.Client(project=os.environ['TIKTOK_TEST_PROJECT'],credentials=Credentials(token),location='australia-southeast1')
def query(q):return [dict(r) for r in client.query(q).result()]
# Regression fixture: latest snapshots, separate dates, and a basic row without engagement.
fixtures={
'ads': [{'ad_id':'1','ad_name':'creative1','campaign_id':'10','adgroup_id':'100','modify_time':'2026-10-25'}, {'ad_id':'2','ad_name':'creative2','campaign_id':'10','adgroup_id':'100','modify_time':'2026-10-25'}],
'campaigns':[{'campaign_id':'10','campaign_name':'KB_SOCIAL_campaign'}],
'ad_groups':[{'adgroup_id':'100','adgroup_name':'group'}],
'ads_basic_data_metrics_by_day':[
 {'ad_id':'1','stat_time_day':'2026-10-01 00:00:00','impressions':'999','clicks':'99','spend':'99','result':'0','_old':True},
 {'ad_id':'1','stat_time_day':'2026-10-01 00:00:00','impressions':'10','clicks':'1','spend':'1','result':'0'},
 {'ad_id':'1','stat_time_day':'2026-10-02 00:00:00','impressions':'20','clicks':'2','spend':'2','result':'1'},
 {'ad_id':'2','stat_time_day':'2026-10-01 00:00:00','impressions':'5','clicks':'0','spend':'0.5','result':'0'}],
'ads_video_play_metrics_by_day':[{'ad_id':'1','stat_time_day':'2026-10-01 00:00:00','video_views_p25':'3','video_views_p50':'2','video_views_p75':'1','video_views_p100':'1','video_play_actions':'6','video_watched_2s':'4'}],
'ads_engagement_metrics_by_day':[
 {'ad_id':'1','stat_time_day':'2026-10-01 00:00:00','likes':'999','follows':'0','comments':'0','clicks_on_music_disc':'0','profile_visits':'0','_old':True},
 {'ad_id':'1','stat_time_day':'2026-10-01 00:00:00','likes':'7','follows':'1','comments':'2','clicks_on_music_disc':'3','profile_visits':'4'},
 {'ad_id':'1','stat_time_day':'2026-10-02 00:00:00','likes':'8','follows':'2','comments':'3','clicks_on_music_disc':'4','profile_visits':'5'}]}
ctes=[]
for table,records in fixtures.items():
 selects=[]
 for record in records:
  r=record.copy();old=r.pop('_old',False);payload=json.dumps(json.dumps(r))
  selects.append(f"SELECT {payload} AS data, TIMESTAMP '2026-10-{'24' if old else '25'} 00:00:00+00' AS _sdc_extracted_at")
 ctes.append('raw_'+table+' AS ('+' UNION ALL '.join(selects)+')')
fixture=render(lambda source,table:'raw_'+table).strip()
fixture='WITH '+',\n'.join(ctes)+',\n'+fixture.removeprefix('WITH').strip()
fixture_rows=query(fixture);assert len(fixture_rows)==3,fixture_rows
assert sum(r['impressions'] for r in fixture_rows)==35
assert sum(r['clicks'] for r in fixture_rows)==3
assert sum(r['media_cost'] for r in fixture_rows)==3.5
assert sum(r['conversions'] for r in fixture_rows)==1
assert sum(r['likes'] or 0 for r in fixture_rows)==15
assert sum(r['follows'] or 0 for r in fixture_rows)==3
assert next(r for r in fixture_rows if r['ad_id']=='2')['likes'] is None
print('Fixture regression PASS: latest snapshots, both ad-days, missing engagement retained.',flush=True)
legacy=MODEL_TEXT;legacy='\n'.join(l for l in legacy.splitlines() if 'tk_engagement_by_day' not in l).replace('include_engagement=true','')
legacy_rows=query('WITH '+',\n'.join(ctes)+',\n'+render(lambda source,table:'raw_'+table,legacy).strip().removeprefix('WITH').strip())
assert len(legacy_rows)==3 and sum(r['impressions'] for r in legacy_rows)==35
assert 'likes' not in legacy_rows[0]
print('Legacy model compatibility PASS.',flush=True)
