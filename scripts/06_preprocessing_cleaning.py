#!/usr/bin/env python3
"""Section 6: apply notebook cleaning rules and write downstream-compatible CSV."""
from pathlib import Path
from functools import reduce
import os, glob, time
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import *
BASE=Path(os.path.expanduser(os.environ.get("TAXI_BASE","~/taxi_project"))).resolve()
RAW=BASE/"raw"; CLEAN=BASE/"clean"; RESULTS=BASE/"output"/"results"; CHARTS=BASE/"charts"
for p in (CLEAN,RESULTS,CHARTS): p.mkdir(parents=True,exist_ok=True)
MONTHS=[x.strip() for x in os.environ.get("TAXI_MONTHS","2023-01,2023-02,2023-03").split(",") if x.strip()]
TYPES={"VendorID":"int","tpep_pickup_datetime":"timestamp","tpep_dropoff_datetime":"timestamp",
"passenger_count":"double","trip_distance":"double","RatecodeID":"double","PULocationID":"int",
"DOLocationID":"int","payment_type":"int","fare_amount":"double","tip_amount":"double",
"tolls_amount":"double","total_amount":"double"}
spark=(SparkSession.builder.master("local[*]").appName("NYC_Taxi_Preprocessing")
 .config("spark.driver.memory",os.environ.get("SPARK_DRIVER_MEMORY","6g"))
 .config("spark.sql.shuffle.partitions",os.environ.get("SPARK_SHUFFLE_PARTITIONS","48"))
 .config("spark.sql.session.timeZone","UTC").config("spark.ui.showConsoleProgress","false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
def load(m):
 p=RAW/f"yellow_tripdata_{m}.parquet"
 if not p.exists(): raise FileNotFoundError(f"{p} missing; run section 4.")
 d=spark.read.parquet(str(p)); return d.select([F.col(k).cast(v).alias(k) for k,v in TYPES.items()])
raw=reduce(lambda a,b:a.unionByName(b),[load(m) for m in MONTHS]); raw_count=int(raw.count())
base=raw.withColumn("duration_min",(F.unix_timestamp("tpep_dropoff_datetime")-F.unix_timestamp("tpep_pickup_datetime"))/60.0)
c=F.col
keys=["tpep_pickup_datetime","tpep_dropoff_datetime","passenger_count","trip_distance","PULocationID","DOLocationID","payment_type","fare_amount","tip_amount","total_amount"]
rules={
"1_pickup_in_selected_months":F.date_format("tpep_pickup_datetime","yyyy-MM").isin(MONTHS),
"2_no_nulls_in_key_columns":reduce(lambda a,b:a&b,[c(k).isNotNull() for k in keys]),
"3_distance_0_to_100":(c("trip_distance")>0)&(c("trip_distance")<=100),
"4a_fare_0_to_500":(c("fare_amount")>0)&(c("fare_amount")<=500),
"4b_total_0_to_1000":(c("total_amount")>0)&(c("total_amount")<=1000),
"4c_tip_not_negative":c("tip_amount")>=0,
"5_passengers_1_to_6":(c("passenger_count")>=1)&(c("passenger_count")<=6),
"6_duration_1_to_180_min":(c("duration_min")>=1)&(c("duration_min")<=180),
"7_valid_zone_ids":c("PULocationID").between(1,265)&c("DOLocationID").between(1,265),
"8_valid_payment_type":c("payment_type").between(1,4),
"9_speed_le_80mph":(c("trip_distance")/(c("duration_min")/60.0))<=80}
rules={k:F.coalesce(v,F.lit(False)) for k,v in rules.items()}
viol=base.select(*[F.sum(F.when(~v,1).otherwise(0)).alias(k) for k,v in rules.items()]).toPandas().T
viol.columns=["records_violating"]; viol["percent_of_raw"]=(viol.records_violating/raw_count*100).round(2)
viol.to_csv(RESULTS/"cleaning_rule_violations.csv")
all_valid=reduce(lambda a,b:a&b,rules.values())
slim=(base.filter(all_valid).dropDuplicates(keys).select(
 F.date_format("tpep_pickup_datetime","yyyy-MM-dd HH:mm:ss").alias("pickup_ts"),
 F.hour("tpep_pickup_datetime").alias("hr"),F.dayofweek("tpep_pickup_datetime").alias("dow"),
 F.month("tpep_pickup_datetime").alias("mon"),c("PULocationID").alias("pu"),c("DOLocationID").alias("dloc"),
 c("payment_type").alias("pay"),c("passenger_count").cast("int").alias("pax"),
 F.round("trip_distance",2).alias("dist"),F.round("duration_min",2).alias("dur"),
 F.round("fare_amount",2).alias("fare"),F.round("tip_amount",2).alias("tip"),
 F.round("tolls_amount",2).alias("tolls"),F.round("total_amount",2).alias("total")))
t=time.time(); slim.coalesce(8).write.mode("overwrite").option("header",False).csv(str(CLEAN)); write_s=round(time.time()-t,2)
schema=StructType([StructField("pickup_ts",StringType()),StructField("hr",IntegerType()),StructField("dow",IntegerType()),
StructField("mon",IntegerType()),StructField("pu",IntegerType()),StructField("dloc",IntegerType()),StructField("pay",IntegerType()),
StructField("pax",IntegerType()),StructField("dist",DoubleType()),StructField("dur",DoubleType()),StructField("fare",DoubleType()),
StructField("tip",DoubleType()),StructField("tolls",DoubleType()),StructField("total",DoubleType())])
clean_count=int(spark.read.schema(schema).csv(str(CLEAN)).count())
removed=raw_count-clean_count; size=sum(os.path.getsize(x) for x in glob.glob(str(CLEAN/"part-*")))/1e6
pct=round(removed/raw_count*100,2) if raw_count else 0
pd.DataFrame([{"months":",".join(MONTHS),"raw_records":raw_count,"cleaned_records":clean_count,
"removed_records":removed,"removed_percent":pct,"clean_csv_size_mb":round(size,2),"write_seconds":write_s}]).to_csv(RESULTS/"cleaning_summary.csv",index=False)
fig,ax=plt.subplots(figsize=(6,4)); ax.bar(["Raw","Cleaned"],[raw_count,clean_count])
for i,v in enumerate([raw_count,clean_count]): ax.text(i,v,f"{v:,}",ha="center",va="bottom")
ax.set_title("Records before and after cleaning"); ax.set_ylabel("Records")
plt.tight_layout(); plt.savefig(CHARTS/"00_cleaning.png",dpi=150); plt.close(fig)
print(f"Raw records: {raw_count:,}\nCleaned records: {clean_count:,}\nRemoved: {removed:,} ({pct:.2f}%)")
print(f"Clean CSV: {CLEAN} ({size:.1f} MB)\nSummary files: {RESULTS}")
spark.stop()
