#!/usr/bin/env python3
"""Write key findings, gather result tables/code/job outputs and build ZIP deliverables."""
import glob, shutil
import pandas as pd
from taxi_common import *

hourly=read_table('hourly'); pickup=read_table('top_pickup'); kpi=read_table('kpi')
metric_values={str(row['metric']):row['value'] for _,row in kpi.iterrows()}
raw_files=sorted(RAW.glob('yellow_tripdata_*.parquet'))
clean_count=None
try:
    clean_count=int(pd.to_numeric(pd.read_csv(CLEAN_DIR/'_SUCCESS',header=None),errors='coerce').count().sum())
except Exception:
    pass
# Spark KPI is the authoritative cleaned-record count. Raw count is recounted only when parquet + PySpark are available.
trip_count=metric_values.get('trips','not available')
raw_line='Raw parquet record count: not recalculated by this final-export stage.'
if raw_files:
    raw_line=f'Raw parquet files available: {len(raw_files)} (raw row count is not recalculated in this export-only stage).'
peak_hour=int(pd.to_numeric(hourly['trips']).idxmax()) if False else int(hourly.loc[pd.to_numeric(hourly['trips']).idxmax(),'hr'])
quiet_hour=int(hourly.loc[pd.to_numeric(hourly['trips']).idxmin(),'hr'])
top_zone=str(pickup.iloc[0]['zone']) if len(pickup) else 'not available'
avg_fare=metric_values.get('avg_fare','not available')
findings=(
 'KEY FINDINGS\n'
 f'Cleaned taxi trips: {float(trip_count):,.0f}\n'
 f'{raw_line}\n'
 f'Peak demand hour: {peak_hour}:00\n'
 f'Quietest hour: {quiet_hour}:00\n'
 f'Top pickup zone: {top_zone}\n'
 f'Average fare: ${avg_fare}\n'
)
(RESULTS/'key_findings.txt').write_text(findings,encoding='utf-8')
print(findings)

DELIV=BASE/'BD_Taxi_Project_Deliverables'
if DELIV.exists(): shutil.rmtree(DELIV)
(DELIV/'charts').mkdir(parents=True); (DELIV/'results').mkdir(); (DELIV/'code').mkdir(); (DELIV/'job_outputs').mkdir()
if CHARTS.exists(): shutil.copytree(CHARTS,DELIV/'charts',dirs_exist_ok=True)
shutil.copytree(RESULTS,DELIV/'results',dirs_exist_ok=True)
shutil.copytree(MR,DELIV/'code'/'mapreduce',dirs_exist_ok=True)
shutil.copytree(PIG,DELIV/'code'/'pig',dirs_exist_ok=True)
# Include every modular Python source file and this run guide.
script_dir=Path(__file__).resolve().parent
shutil.copytree(script_dir,DELIV/'code'/'modular_scripts',dirs_exist_ok=True,
    ignore=shutil.ignore_patterns('__pycache__','*.pyc'))
for folder in list(OUT.glob('mr_*'))+list(OUT.glob('pig_*')):
    if folder.is_dir(): shutil.copytree(folder,DELIV/'job_outputs'/folder.name,dirs_exist_ok=True)
archive=shutil.make_archive(str(DELIV),'zip',root_dir=DELIV)
print('Deliverables folder:',DELIV)
print('ZIP archive:',archive)
print('Final export and packaging complete.')
