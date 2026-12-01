# NYC Taxi project — Sections 2–7 (WSL/Linux)

These scripts adapt Sections 2–7 of `BD_Taxi_Analytics_Hadoop_Pig_Spark (1).ipynb`
for terminal execution. Section 1 software installation is assumed complete.

## Expected environment
- Java, Hadoop, and PySpark already installed
- Python virtual environment activated
- Hadoop at `/usr/local/hadoop` by default
- Project base at `~/taxi_project` by default

Set paths if needed:
```bash
export TAXI_BASE="$HOME/taxi_project"
export HADOOP_HOME="/usr/local/hadoop"
export PIG_HOME="/usr/local/pig"
export PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PIG_HOME/bin:$PATH"
```

Install Python packages:
```bash
python -m pip install -r requirements.txt
```

## Run all six sections
```bash
python run_sections_2_to_7.py
```

Or run individually:
```bash
python 02_project_configuration.py
python 03_hdfs_setup.py
python 04_download_dataset.py
python 05_spark_explore_raw.py
python 06_preprocessing_cleaning.py
python 07_load_cleaned_data_hdfs.py
```

## What they create
- `raw/`: three monthly TLC Parquet files and taxi zone lookup CSV
- `zones_tsv/`: Pig-compatible tab-separated zone lookup
- `clean/`: 14-column cleaned CSV part files (input for later MapReduce/Pig/Spark)
- `output/results/`: raw sample, statistics, null counts, cleaning violations, cleaning summary, HDFS input path
- `charts/00_cleaning.png`: raw-versus-cleaned record count chart
- HDFS: `/taxi/raw`, `/taxi/clean`, `/taxi/zones`

Keep `TAXI_MONTHS` identical across stages 4–6. Default is `2023-01,2023-02,2023-03`.
For example:
```bash
export TAXI_MONTHS="2023-01,2023-02,2023-03"
```

## Important
- Do not run HDFS setup with `sudo`; use your normal WSL user.
- The HDFS setup configures `$HADOOP_HOME/etc/hadoop/core-site.xml` and `hdfs-site.xml`.
- It formats the NameNode only if no existing NameNode metadata is present. It does not delete existing HDFS data.
- Downloading three months of Parquet data requires substantial disk space. If automatic downloads fail, obtain the files from the official NYC TLC Trip Record Data page and put them in `~/taxi_project/raw/`.
- Section 6 overwrites `clean/` when rerun.
- The generated `clean/` and `zones_tsv/` folders are compatible with the later modular analytics scripts.
