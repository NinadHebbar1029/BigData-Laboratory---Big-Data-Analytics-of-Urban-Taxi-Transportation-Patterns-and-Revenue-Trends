#!/usr/bin/env python3
"""Shared configuration and helpers for the modular NYC taxi analytics project."""
from __future__ import annotations
import os, glob, json, subprocess
from pathlib import Path
import pandas as pd

BASE = Path(os.path.expanduser(os.environ.get('TAXI_BASE', '~/taxi_project'))).resolve()
RAW = BASE / 'raw'
CLEAN_DIR = BASE / 'clean'
ZONES_DIR = BASE / 'zones_tsv'
OUT = BASE / 'output'
RESULTS = OUT / 'results'
CHARTS = BASE / 'charts'
MR = BASE / 'mapreduce'
PIG = BASE / 'pig'
PIG_LOGS = BASE / 'pig_logs'
HADOOP_HOME = Path(os.environ.get('HADOOP_HOME', '/usr/local/hadoop'))
PIG_HOME = Path(os.environ.get('PIG_HOME', '/usr/local/pig'))
TIMING_FILE = RESULTS / 'stage_timings.json'

for folder in (OUT, RESULTS, CHARTS, MR, PIG, PIG_LOGS):
    folder.mkdir(parents=True, exist_ok=True)

pd.set_option('display.max_rows', None)
pd.set_option('display.max_columns', None)
pd.set_option('display.width', 240)
pd.set_option('display.max_colwidth', 80)
PAY = {1: 'Credit card', 2: 'Cash', 3: 'No charge', 4: 'Dispute'}
DOW = {1: 'Sun', 2: 'Mon', 3: 'Tue', 4: 'Wed', 5: 'Thu', 6: 'Fri', 7: 'Sat'}


def require_inputs():
    if not list(CLEAN_DIR.glob('part-*')):
        raise SystemExit(f'ERROR: no cleaned CSV part files found in {CLEAN_DIR}. Check TAXI_BASE.')
    if not list(ZONES_DIR.glob('part-*')):
        raise SystemExit(f'ERROR: no zone TSV part files found in {ZONES_DIR}. Check preprocessing output.')


def load_zones():
    require_inputs()
    files = sorted(ZONES_DIR.glob('part-*'))
    zones = pd.concat([pd.read_csv(p, sep='\t', header=None,
        names=['zid', 'borough', 'zone', 'svc']) for p in files], ignore_index=True)
    zones['zid'] = pd.to_numeric(zones['zid'], errors='coerce')
    zones = zones.dropna(subset=['zid']).drop_duplicates('zid')
    zones['zid'] = zones['zid'].astype(int)
    return zones.fillna('Unknown')


def show_table(obj, title=None):
    if title:
        print('\n' + '=' * 90 + '\n' + title + '\n' + '=' * 90)
    print(obj.to_string() if hasattr(obj, 'to_string') else obj)


def save_table(name, frame, index=False):
    RESULTS.mkdir(parents=True, exist_ok=True)
    path = RESULTS / f'{name}.csv'
    frame.to_csv(path, index=index)
    print(f'Saved {path}')


def read_table(name):
    path = RESULTS / f'{name}.csv'
    if not path.exists():
        raise FileNotFoundError(f'Missing {path}. Run the preceding project stage first.')
    return pd.read_csv(path)


def load_timings():
    if TIMING_FILE.exists():
        try:
            return json.loads(TIMING_FILE.read_text())
        except Exception:
            pass
    return {'MapReduce': {}, 'Pig': {}, 'Spark': {}}


def save_timings(timings):
    RESULTS.mkdir(parents=True, exist_ok=True)
    TIMING_FILE.write_text(json.dumps(timings, indent=2))


def spark_schema():
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
    return StructType([
        StructField('pickup_ts', StringType()), StructField('hr', IntegerType()),
        StructField('dow', IntegerType()), StructField('mon', IntegerType()),
        StructField('pu', IntegerType()), StructField('dloc', IntegerType()),
        StructField('pay', IntegerType()), StructField('pax', IntegerType()),
        StructField('dist', DoubleType()), StructField('dur', DoubleType()),
        StructField('fare', DoubleType()), StructField('tip', DoubleType()),
        StructField('tolls', DoubleType()), StructField('total', DoubleType())
    ])


def start_spark(app_name):
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master('local[*]').appName(app_name)
        .config('spark.driver.memory', os.environ.get('SPARK_DRIVER_MEMORY', '6g'))
        .config('spark.sql.shuffle.partitions', os.environ.get('SPARK_SHUFFLE_PARTITIONS', '48'))
        .config('spark.sql.session.timeZone', 'UTC')
        .config('spark.ui.showConsoleProgress', 'false').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    return spark


def read_clean_spark(spark):
    require_inputs()
    return spark.read.schema(spark_schema()).csv(str(CLEAN_DIR))


def pig_env():
    env = os.environ.copy()
    for key in ('HADOOP_HOME', 'HADOOP_CONF_DIR', 'HADOOP_PREFIX', 'HADOOP_CLASSPATH'):
        env.pop(key, None)
    env['PATH'] = str(PIG_HOME / 'bin') + ':' + ':'.join(
        p for p in env.get('PATH', '').split(':') if 'hadoop' not in p.lower())
    env['PIG_HOME'] = str(PIG_HOME)
    return env


def locate_streaming_jar():
    jars = sorted(glob.glob(str(HADOOP_HOME / 'share/hadoop/tools/lib/hadoop-streaming-*.jar')))
    if not jars:
        raise FileNotFoundError(f'Could not find Hadoop Streaming JAR under {HADOOP_HOME}. Check HADOOP_HOME.')
    return jars[-1]
