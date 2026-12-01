#!/usr/bin/env python3
"""Section 7: upload source, cleaned and zone files to HDFS and verify."""
from pathlib import Path
import os, subprocess
BASE=Path(os.path.expanduser(os.environ.get("TAXI_BASE","~/taxi_project"))).resolve()
RAW=BASE/"raw"; CLEAN=BASE/"clean"; ZONES=BASE/"zones_tsv"; RESULTS=BASE/"output"/"results"
HDFS=Path(os.environ.get("HADOOP_HOME","/usr/local/hadoop")).expanduser()/"bin"/"hdfs"
RESULTS.mkdir(parents=True,exist_ok=True)
if not HDFS.exists(): raise SystemExit(f"Cannot find {HDFS}; set HADOOP_HOME.")
for folder in (CLEAN,ZONES):
 if not list(folder.glob("part-*")): raise SystemExit(f"No part files in {folder}; run Sections 5 and 6.")
def run(args,check=True): return subprocess.run(args,text=True,capture_output=True,check=check)
run([str(HDFS),"dfs","-mkdir","-p","/taxi/raw","/taxi/clean","/taxi/zones"])
for p in sorted(RAW.glob("yellow_tripdata_*.parquet")): run([str(HDFS),"dfs","-put","-f",str(p),"/taxi/raw/"])
for p in sorted(CLEAN.glob("part-*")): run([str(HDFS),"dfs","-put","-f",str(p),"/taxi/clean/"])
for p in sorted(ZONES.glob("part-*")): run([str(HDFS),"dfs","-put","-f",str(p),"/taxi/zones/"])
print("HDFS listing:\n",run([str(HDFS),"dfs","-ls","-h","/taxi/raw","/taxi/clean","/taxi/zones"]).stdout)
print("HDFS disk usage:\n",run([str(HDFS),"dfs","-du","-h","/taxi"]).stdout)
fsck=run([str(HDFS),"fsck","/taxi/clean","-files","-blocks"],check=False)
print("HDFS fsck:\n","\n".join(fsck.stdout.splitlines()[-15:]))
mr_input="hdfs://localhost:9000/taxi/clean"
(RESULTS/"hdfs_input_path.txt").write_text(mr_input+"\n")
print("MapReduce HDFS input:",mr_input)
