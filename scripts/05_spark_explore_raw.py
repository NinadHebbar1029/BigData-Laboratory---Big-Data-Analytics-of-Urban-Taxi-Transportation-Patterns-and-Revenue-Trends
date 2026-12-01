#!/usr/bin/env python3
"""Section 5: load raw data in Spark and explore schema, counts, sample, stats and nulls."""
from pathlib import Path
from functools import reduce
import os, pandas as pd
from pyspark.sql import SparkSession, DataFrame, functions as F
BASE=Path(os.path.expanduser(os.environ.get("TAXI_BASE","~/taxi_project"))).resolve()
RAW=BASE/"raw"; RESULTS=BASE/"output"/"results"; ZONES=BASE/"zones_tsv"
RESULTS.mkdir(parents=True,exist_ok=True)
MONTHS=[x.strip() for x in os.environ.get("TAXI_MONTHS","2023-01,2023-02,2023-03").split(",") if x.strip()]
TYPES={"VendorID":"int","tpep_pickup_datetime":"timestamp","tpep_dropoff_datetime":"timestamp",
"passenger_count":"double","trip_distance":"double","RatecodeID":"double","PULocationID":"int",
"DOLocationID":"int","payment_type":"int","fare_amount":"double","tip_amount":"double",
"tolls_amount":"double","total_amount":"double"}
spark=(SparkSession.builder.master("local[*]").appName("NYC_Taxi_Raw_Exploration")
 .config("spark.driver.memory",os.environ.get("SPARK_DRIVER_MEMORY","6g"))
 .config("spark.sql.shuffle.partitions",os.environ.get("SPARK_SHUFFLE_PARTITIONS","48"))
 .config("spark.sql.session.timeZone","UTC").config("spark.ui.showConsoleProgress","false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
def load(m):
 p=RAW/f"yellow_tripdata_{m}.parquet"
 if not p.exists(): raise FileNotFoundError(f"{p} missing; run section 4.")
 d=spark.read.parquet(str(p))
 return d.select([F.col(k).cast(v).alias(k) for k,v in TYPES.items()])
monthly={m:load(m) for m in MONTHS}; raw=reduce(DataFrame.unionByName,monthly.values())
counts={m:int(d.count()) for m,d in monthly.items()}; total=int(raw.count())
print("Spark",spark.version,"| cores:",spark.sparkContext.defaultParallelism)
print("Records per month:",counts); print("TOTAL RAW RECORDS:",f"{total:,}")
raw.printSchema()
sample=raw.limit(10).toPandas(); sample.to_csv(RESULTS/"raw_sample.csv",index=False)
stats=raw.select("passenger_count","trip_distance","fare_amount","tip_amount","total_amount").describe().toPandas()
stats.to_csv(RESULTS/"raw_statistical_summary.csv",index=False)
nulls=raw.select([F.sum(F.col(c).isNull().cast("long")).alias(c) for c in raw.columns]).toPandas().T
nulls.columns=["null_count"]; nulls["null_percent"]=(nulls.null_count/total*100).round(3)
nulls.to_csv(RESULTS/"raw_null_counts.csv")
print("\nSample rows:\n",sample.to_string(index=False))
print("\nSummary:\n",stats.to_string(index=False))
print("\nNull counts:\n",nulls.to_string())
zones=pd.read_csv(RAW/"taxi_zone_lookup.csv"); zones.columns=["zid","borough","zone","svc"]; zones=zones.fillna("Unknown")
zones.to_csv(RESULTS/"taxi_zone_lookup_normalized.csv",index=False)
spark.createDataFrame(zones).coalesce(1).write.mode("overwrite").option("sep","\t").option("header",False).csv(str(ZONES))
print(f"Zone lookup: {len(zones)} rows; Pig TSV folder: {ZONES}")
spark.stop()
