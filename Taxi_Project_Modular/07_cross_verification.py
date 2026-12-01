#!/usr/bin/env python3
"""Cross-check hourly totals and top pickup zones across MapReduce, Pig and Spark."""
import pandas as pd
from taxi_common import *

mr=read_table('mr_hourly'); pig=read_table('pig_hourly'); spark=read_table('hourly')
for frame in (mr,pig,spark):
    frame['hr']=pd.to_numeric(frame['hr'],errors='coerce').astype('Int64')
    frame['trips']=pd.to_numeric(frame['trips'],errors='coerce')
comparison=(mr[['hr','trips']].rename(columns={'trips':'mapreduce'})
    .merge(pig[['hr','trips']].rename(columns={'trips':'pig'}),on='hr',how='outer')
    .merge(spark[['hr','trips']].rename(columns={'trips':'spark'}),on='hr',how='outer')
    .sort_values('hr'))
comparison['all_match']=(comparison['mapreduce']==comparison['pig']) & (comparison['pig']==comparison['spark'])
show_table(comparison,'CROSS-VERIFICATION — HOURLY TRIP COUNTS')
print('Hourly trip counts identical in MapReduce, Pig and Spark:',bool(comparison['all_match'].all()))
mr_zones=read_table('mr_top_zones'); pig_zones=read_table('pig_top_zones'); spark_zones=read_table('top_pickup')
mr_names=list(mr_zones['zone'].astype(str)); pig_names=list(pig_zones['zone'].astype(str)); spark_names=list(spark_zones['zone'].astype(str))
print('Top-10 pickup zones identical in MapReduce and Pig:',mr_names==pig_names)
print('Top-10 pickup zones identical in Pig and Spark:',pig_names==spark_names)
print('Total trips — MapReduce: {:,.0f} | Pig: {:,.0f} | Spark: {:,.0f}'.format(
    pd.to_numeric(mr['trips']).sum(),pd.to_numeric(pig['trips']).sum(),pd.to_numeric(spark['trips']).sum()))
save_table('cross_verification',comparison)
summary=pd.DataFrame([
 {'check':'Hourly counts MapReduce vs Pig vs Spark','passed':bool(comparison['all_match'].all())},
 {'check':'Top 10 pickup zones MapReduce vs Pig','passed':mr_names==pig_names},
 {'check':'Top 10 pickup zones Pig vs Spark','passed':pig_names==spark_names},
])
show_table(summary,'CROSS-VERIFICATION SUMMARY'); save_table('cross_verification_summary',summary)
