#!/usr/bin/env python3
"""Run the two Spark SQL window/ranking analyses from the fixed project."""
from pyspark.sql import functions as F
from taxi_common import *

zones_pd=load_zones(); spark=start_spark('BD_Taxi_Spark_SQL')
try:
    df=read_clean_spark(spark); zones=spark.createDataFrame(zones_pd)
    df.createOrReplaceTempView('trips'); zones.createOrReplaceTempView('zones')
    ranked=spark.sql('''
      SELECT * FROM (
        SELECT z.borough, z.zone, COUNT(*) AS trips, ROUND(SUM(t.total),0) AS revenue,
          RANK() OVER (PARTITION BY z.borough ORDER BY COUNT(*) DESC) AS rank_in_borough
        FROM trips t JOIN zones z ON t.pu=z.zid
        GROUP BY z.borough,z.zone
      ) x WHERE rank_in_borough<=3 ORDER BY borough,rank_in_borough
    ''').toPandas()
    show_table(ranked,'SPARK SQL — TOP 3 PICKUP ZONES IN EACH BOROUGH'); save_table('sql_rank',ranked)
    peak=spark.sql('''
      SELECT mon,hr,ROUND(SUM(total),0) AS revenue,
        RANK() OVER (PARTITION BY mon ORDER BY SUM(total) DESC) AS rnk
      FROM trips GROUP BY mon,hr
    ''').filter('rnk=1').orderBy('mon').toPandas()
    show_table(peak,'SPARK SQL — PEAK REVENUE HOUR FOR EACH MONTH'); save_table('peak_revenue',peak)
    print('\nSpark SQL stage complete.')
finally: spark.stop()
