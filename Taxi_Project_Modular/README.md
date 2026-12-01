# NYC Taxi Big Data Analytics — Modular WSL scripts

These scripts split the fixed continuation workflow into separate, executable stages. They use the existing cleaned data and zone lookup; they do **not** rerun data download or preprocessing.

## Project layout expected on WSL

By default, scripts expect:

```text
~/taxi_project/
  raw/                 # optional raw yellow_tripdata_*.parquet files
  clean/               # cleaned CSV part-* files (required)
  zones_tsv/           # zone lookup TSV part-* files (required)
  output/
  charts/
  mapreduce/
  pig/
  pig_logs/
```

## Files

- `taxi_common.py` — shared paths, schema, Spark startup, table and timing helpers.
- `01_hadoop_mapreduce.py` — creates mapper/reducer and runs six Hadoop Streaming jobs.
- `02_apache_pig.py` — creates five `.pig` programs and executes them in Pig local mode.
- `03_apache_spark_analytics.py` — Spark DataFrame KPI, time, payment, zones, routes, distance, passengers, airport and heatmap analysis.
- `04_spark_sql.py` — borough ranking and peak monthly revenue hour using Spark SQL window functions.
- `05_spark_mllib.py` — Linear Regression, Random Forest, feature importance, K-Means and correlation matrix.
- `06_charts_after_correlation.py` — the standalone chart-generation script (13 main charts and an optional benchmark chart); saves PNGs and `charts/index.html`.
- `07_cross_verification.py` — compares hourly counts and top pickup zones across MapReduce, Pig and Spark.
- `08_performance_benchmark.py` — times hourly and top-zone tasks and saves `14_performance.png`.
- `09_final_results.py` — writes key findings and packages charts, result CSVs, source code and job outputs into a ZIP.
- `run_all.py` — executes all stages in order.

## Install/check dependencies

Use the same WSL Ubuntu environment where Hadoop, Pig and Spark are already configured. Python packages required:

```bash
python3 -m pip install pandas numpy matplotlib pyspark
```

Check the executables and environment:

```bash
python3 --version
java -version
hadoop version
pig -version
python3 -c "import pyspark, pandas, numpy, matplotlib; print('Python packages OK')"
echo "$HADOOP_HOME"
echo "$PIG_HOME"
```

If Hadoop/Pig are not on the standard paths, export their actual install locations before running:

```bash
export HADOOP_HOME=/usr/local/hadoop
export PIG_HOME=/usr/local/pig
export PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PIG_HOME/bin:$PATH"
```

Adjust those paths if your installations are elsewhere.

## Copy/extract and execute in WSL

1. Put/extract this folder at `~/taxi_project/modular_scripts`.
2. Open Ubuntu/WSL and run:

```bash
cd ~/taxi_project/modular_scripts
python3 run_all.py
```

To run only one stage, execute it in sequence after its prerequisites. For example:

```bash
cd ~/taxi_project/modular_scripts
python3 01_hadoop_mapreduce.py
python3 02_apache_pig.py
python3 03_apache_spark_analytics.py
python3 04_spark_sql.py
python3 05_spark_mllib.py
python3 06_charts_after_correlation.py
python3 07_cross_verification.py
python3 08_performance_benchmark.py
python3 09_final_results.py
```

You can set a different project directory without editing scripts:

```bash
export TAXI_BASE="$HOME/taxi_project"
```

## View charts and deliverables

```bash
explorer.exe "$(wslpath -w ~/taxi_project/charts/index.html)"
explorer.exe "$(wslpath -w ~/taxi_project/BD_Taxi_Project_Deliverables)"
```

Final archive:

```text
~/taxi_project/BD_Taxi_Project_Deliverables.zip
```

## Important notes

- Run the stages in order. Cross-verification and benchmarking need the earlier Hadoop, Pig and Spark outputs.
- The scripts use Hadoop Streaming local mode and Pig local mode, matching the single-machine execution design in the original project.
- All tabular outputs are written to `~/taxi_project/output/results/` as CSV files. Execution timings are stored in `stage_timings.json`.
- Charts are saved as PNG files. `plt.show()` is not used, so this works with headless WSL terminals.
- The scripts do not overwrite `clean/` or `zones_tsv/`.
