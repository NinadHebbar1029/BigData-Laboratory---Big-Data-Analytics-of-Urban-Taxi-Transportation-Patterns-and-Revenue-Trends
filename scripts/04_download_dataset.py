#!/usr/bin/env python3
"""Section 4: download NYC TLC trip Parquet files and zone lookup."""
from pathlib import Path
import os
from urllib.request import Request, urlopen
BASE=Path(os.path.expanduser(os.environ.get("TAXI_BASE","~/taxi_project"))).resolve()
RAW=BASE/"raw"; RAW.mkdir(parents=True,exist_ok=True)
MONTHS=[x.strip() for x in os.environ.get("TAXI_MONTHS","2023-01,2023-02,2023-03").split(",") if x.strip()]
URL="https://d37ci6vzurychx.cloudfront.net"
def download(url,dest):
    if dest.exists() and dest.stat().st_size: print("Already downloaded:",dest.name); return
    tmp=dest.with_suffix(dest.suffix+".part"); print("Downloading",dest.name)
    try:
        req=Request(url,headers={"User-Agent":"Mozilla/5.0"})
        with urlopen(req,timeout=120) as response, open(tmp,"wb") as f:
            while True:
                chunk=response.read(1024*1024)
                if not chunk: break
                f.write(chunk)
        if not tmp.stat().st_size: raise RuntimeError("Empty download")
        tmp.replace(dest)
    except Exception:
        tmp.unlink(missing_ok=True); raise
for m in MONTHS: download(f"{URL}/trip-data/yellow_tripdata_{m}.parquet",RAW/f"yellow_tripdata_{m}.parquet")
download(f"{URL}/misc/taxi_zone_lookup.csv",RAW/"taxi_zone_lookup.csv")
for p in sorted(RAW.iterdir()):
    if p.is_file(): print(f"{p.name:40s} {p.stat().st_size/1e6:8.1f} MB")
missing=[m for m in MONTHS if not (RAW/f"yellow_tripdata_{m}.parquet").exists()]
if missing or not (RAW/"taxi_zone_lookup.csv").exists(): raise SystemExit(f"Missing data: {missing}")
