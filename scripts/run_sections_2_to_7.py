#!/usr/bin/env python3
"""Run notebook Sections 2–7 in sequence; stop if any stage fails."""
import os, subprocess, sys
from pathlib import Path
HERE=Path(__file__).resolve().parent
STAGES=["02_project_configuration.py","03_hdfs_setup.py","04_download_dataset.py",
"05_spark_explore_raw.py","06_preprocessing_cleaning.py","07_load_cleaned_data_hdfs.py"]
env=os.environ.copy(); env.setdefault("TAXI_BASE",str(Path.home()/"taxi_project"))
for stage in STAGES:
 print("\n"+"="*76+"\nRUNNING "+stage+"\n"+"="*76,flush=True)
 subprocess.run([sys.executable,str(HERE/stage)],check=True,env=env)
print("\nSections 2–7 completed successfully.")
