#!/usr/bin/env python3
"""Section 2: project configuration, imports and helper functions."""
from pathlib import Path
import os, subprocess, json, time, glob, shutil, re, math
import pandas as pd
import numpy as np

BASE = Path(os.path.expanduser(os.environ.get("TAXI_BASE", "~/taxi_project"))).resolve()
RAW, CLEAN_DIR, ZONES_DIR = BASE/"raw", BASE/"clean", BASE/"zones_tsv"
OUT, RESULTS, CHARTS = BASE/"output", BASE/"output"/"results", BASE/"charts"
MR, PIG, PIG_LOGS = BASE/"mapreduce", BASE/"pig", BASE/"pig_logs"
HADOOP_HOME = Path(os.environ.get("HADOOP_HOME", "/usr/local/hadoop")).expanduser()
PIG_HOME = Path(os.environ.get("PIG_HOME", "/usr/local/pig")).expanduser()
MONTHS = [x.strip() for x in os.environ.get("TAXI_MONTHS","2023-01,2023-02,2023-03").split(",") if x.strip()]
PAY = {1:"Credit card",2:"Cash",3:"No charge",4:"Dispute"}
DOW = {1:"Sun",2:"Mon",3:"Tue",4:"Wed",5:"Thu",6:"Fri",7:"Sat"}
for p in (RAW,CLEAN_DIR,ZONES_DIR,OUT,RESULTS,CHARTS,MR,PIG,PIG_LOGS): p.mkdir(parents=True,exist_ok=True)

def pig_env():
    env=os.environ.copy()
    for k in ("HADOOP_HOME","HADOOP_CONF_DIR","HADOOP_PREFIX","HADOOP_CLASSPATH"): env.pop(k,None)
    env["PIG_HOME"]=str(PIG_HOME)
    env["PATH"]=str(PIG_HOME/"bin")+":"+env.get("PATH","")
    return env

print("Configuration ready")
print("Project:",BASE)
print("Months:",MONTHS)
print("Hadoop:",HADOOP_HOME)
print("Pig:",PIG_HOME)
