#!/usr/bin/env python3
"""Section 3: configure and start single-node HDFS. Existing HDFS data is preserved."""
from pathlib import Path
import os, subprocess, time

BASE=Path(os.path.expanduser(os.environ.get("TAXI_BASE","~/taxi_project"))).resolve()
HH=Path(os.environ.get("HADOOP_HOME","/usr/local/hadoop")).expanduser()
HDFS=HH/"bin"/"hdfs"; CONF=HH/"etc"/"hadoop"
ROOT=BASE/"hdfs"; NAME=ROOT/"name"; DATA=ROOT/"data"; TMP=ROOT/"tmp"
if not HDFS.exists(): raise SystemExit(f"Cannot find {HDFS}; set HADOOP_HOME.")
for p in (NAME,DATA,TMP): p.mkdir(parents=True,exist_ok=True)
CONF.mkdir(parents=True,exist_ok=True)
core = ('<?xml version="1.0"?>\n<configuration>\n'
        ' <property><name>fs.defaultFS</name><value>hdfs://localhost:9000</value></property>\n'
        f' <property><name>hadoop.tmp.dir</name><value>{TMP}</value></property>\n</configuration>\n')
site = ('<?xml version="1.0"?>\n<configuration>\n'
        ' <property><name>dfs.replication</name><value>1</value></property>\n'
        ' <property><name>dfs.permissions.enabled</name><value>false</value></property>\n'
        f' <property><name>dfs.namenode.name.dir</name><value>file://{NAME}</value></property>\n'
        f' <property><name>dfs.datanode.data.dir</name><value>file://{DATA}</value></property>\n</configuration>\n')
(CONF/"core-site.xml").write_text(core); (CONF/"hdfs-site.xml").write_text(site)
env=os.environ.copy(); env["HADOOP_HOME"]=str(HH)
env["PATH"]=str(HH/"bin")+":"+str(HH/"sbin")+":"+env.get("PATH","")
env.setdefault("HADOOP_HEAPSIZE_MAX","768m")
def run(args): return subprocess.run(args,text=True,capture_output=True,env=env)
# Only format a genuinely new NameNode; never wipe the user's HDFS directory.
if not list(NAME.glob("current")):
    print("Initializing new NameNode metadata...")
    r=run([str(HDFS),"namenode","-format","-nonInteractive"])
    if r.returncode: print(r.stdout,r.stderr); raise SystemExit("NameNode format failed.")
else: print("Existing NameNode metadata found; skipping format.")
for daemon in ("namenode","datanode"):
    r=run([str(HDFS),"--daemon","start",daemon])
    if r.returncode: print(r.stdout,r.stderr); raise SystemExit(f"Failed to start {daemon}.")
print("Waiting for HDFS...")
for _ in range(30):
    r=run([str(HDFS),"dfs","-ls","/"])
    if r.returncode==0: break
    time.sleep(2)
else: raise SystemExit("HDFS did not become ready. Check Hadoop logs/Java.")
print("HDFS is running.")
print(run([str(HDFS),"dfsadmin","-report"]).stdout[:2500])
