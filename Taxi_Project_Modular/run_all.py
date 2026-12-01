#!/usr/bin/env python3
"""Run the complete modular taxi analytics pipeline in the required order."""
import subprocess, sys
from pathlib import Path

HERE=Path(__file__).resolve().parent
STAGES=[
 '01_hadoop_mapreduce.py',
 '02_apache_pig.py',
 '03_apache_spark_analytics.py',
 '04_spark_sql.py',
 '05_spark_mllib.py',
 '06_charts_after_correlation.py',
 '07_cross_verification.py',
 '08_performance_benchmark.py',
 '09_final_results.py',
]
print('Project base defaults to ~/taxi_project. Override with TAXI_BASE=/path/to/project if needed.')
for stage in STAGES:
    print('\n'+'#'*88+'\nRUNNING '+stage+'\n'+'#'*88,flush=True)
    subprocess.run([sys.executable,str(HERE/stage)],cwd=str(HERE),check=True)
print('\nALL STAGES COMPLETED SUCCESSFULLY.')
