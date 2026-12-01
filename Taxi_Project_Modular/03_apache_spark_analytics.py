#!/usr/bin/env python3
"""Run the Spark DataFrame analytics (KPI, time, payment, zone, route, distance)."""
import pandas as pd
from pyspark.sql import functions as F, Window
from pyspark import StorageLevel
from taxi_common import *

zones_pd=load_zones(); spark=start_spark('BD_Taxi_Spark_DataFrame_Analytics')
try:
    df=read_clean_spark(spark).persist(StorageLevel.MEMORY_AND_DISK)
    count=df.count(); zones=spark.createDataFrame(zones_pd)
    print(f'Loaded {count:,} cleaned taxi trips and {len(zones_pd):,} zones.')
    # 10.1 KPI table
    k=(df.agg(F.count('*').alias('trips'),F.sum('total').alias('revenue'),F.avg('fare').alias('avg_fare'),
        F.avg('tip').alias('avg_tip'),F.avg('dist').alias('avg_distance_mi'),F.avg('dur').alias('avg_duration_min'),
        F.avg('pax').alias('avg_passengers')).toPandas().T)
    k.columns=['value']; k=k.round(2); k.index.name='metric'
    show_table(k,'SPARK 10.1 — KEY PERFORMANCE INDICATORS'); save_table('kpi',k.reset_index())
    # 10.2 Hourly demand and revenue
    hourly=(df.groupBy('hr').agg(F.count('*').alias('trips'),F.round(F.sum('total'),2).alias('revenue'),
        F.round(F.avg('fare'),2).alias('avg_fare'),F.round(F.avg('tip'),2).alias('avg_tip')).orderBy('hr').toPandas())
    show_table(hourly,'SPARK 10.2 — HOURLY DEMAND AND REVENUE'); save_table('hourly',hourly)
    # 10.3 Weekday/weekend by hour
    daytype=(df.withColumn('daytype',F.when(F.col('dow').isin(1,7),'Weekend').otherwise('Weekday'))
        .groupBy('daytype','hr').agg(F.count('*').alias('trips'),F.round(F.avg('fare'),2).alias('avg_fare'))
        .orderBy('daytype','hr').toPandas())
    show_table(daytype.pivot(index='hr',columns='daytype',values='trips'),'SPARK 10.3 — WEEKDAY VS WEEKEND DEMAND'); save_table('daytype',daytype)
    # 10.4 Day of week
    dow=df.groupBy('dow').agg(F.count('*').alias('trips'),F.round(F.sum('total'),2).alias('revenue'),F.round(F.avg('fare'),2).alias('avg_fare')).orderBy('dow').toPandas()
    dow['day']=dow['dow'].map(DOW); show_table(dow,'SPARK 10.4 — DAY OF WEEK'); save_table('dow',dow)
    # 10.5 Monthly revenue
    monthly=df.groupBy('mon').agg(F.count('*').alias('trips'),F.round(F.sum('total'),2).alias('revenue'),F.round(F.avg('fare'),2).alias('avg_fare'),F.round(F.avg('tip'),2).alias('avg_tip')).orderBy('mon').toPandas()
    show_table(monthly,'SPARK 10.5 — MONTHLY REVENUE TREND'); save_table('monthly',monthly)
    # 10.6 Daily revenue and 7-day moving average
    daily=df.groupBy(F.to_date('pickup_ts').alias('day')).agg(F.count('*').alias('trips'),F.sum('total').alias('revenue'))
    w=Window.orderBy('day').rowsBetween(-6,0)
    daily=daily.withColumn('revenue_ma7',F.avg('revenue').over(w)).orderBy('day').toPandas()
    show_table(daily.head(10),'SPARK 10.6 — DAILY REVENUE (FIRST 10 ROWS)'); save_table('daily',daily)
    # 10.7 Payment type
    payment=df.groupBy('pay').agg(F.count('*').alias('trips'),F.round(F.sum('total'),2).alias('revenue'),F.round(F.avg('fare'),2).alias('avg_fare'),
        F.round(F.sum('tip'),2).alias('tips'),F.round(F.sum('fare'),2).alias('fares')).orderBy('pay').toPandas()
    payment['method']=payment['pay'].map(PAY); payment['tip_pct_of_fare']=(payment['tips']/payment['fares']*100).round(2)
    payment['revenue_share_%']=(payment['revenue']/payment['revenue'].sum()*100).round(2)
    show_table(payment,'SPARK 10.7 — PAYMENT TYPE REVENUE AND TIPPING'); save_table('payment',payment)
    # 10.8 Top pickup/dropoff zones and borough revenue
    zb=F.broadcast(zones)
    top_pickup=(df.groupBy('pu').agg(F.count('*').alias('trips'),F.round(F.sum('total'),2).alias('revenue'))
        .join(zb,F.col('pu')==F.col('zid')).select('zone','borough','trips','revenue').orderBy(F.desc('trips')).limit(10).toPandas())
    top_dropoff=(df.groupBy('dloc').agg(F.count('*').alias('trips'),F.round(F.sum('total'),2).alias('revenue'))
        .join(zb,F.col('dloc')==F.col('zid')).select('zone','borough','trips','revenue').orderBy(F.desc('trips')).limit(10).toPandas())
    borough=(df.join(zb,F.col('pu')==F.col('zid')).groupBy('borough').agg(F.count('*').alias('trips'),F.round(F.sum('total'),2).alias('revenue')).orderBy(F.desc('revenue')).toPandas())
    show_table(top_pickup,'SPARK 10.8 — TOP 10 PICKUP ZONES'); show_table(top_dropoff,'SPARK 10.8 — TOP 10 DROPOFF ZONES'); show_table(borough,'SPARK 10.8 — REVENUE BY BOROUGH')
    save_table('top_pickup',top_pickup); save_table('top_dropoff',top_dropoff); save_table('borough',borough)
    # 10.9 Busiest routes
    zp=zones.select(F.col('zid').alias('pu'),F.col('zone').alias('pickup_zone')); zd=zones.select(F.col('zid').alias('dloc'),F.col('zone').alias('dropoff_zone'))
    routes=(df.groupBy('pu','dloc').agg(F.count('*').alias('trips'),F.round(F.avg('fare'),2).alias('avg_fare'))
        .orderBy(F.desc('trips')).limit(10).join(F.broadcast(zp),'pu').join(F.broadcast(zd),'dloc')
        .orderBy(F.desc('trips')).select('pickup_zone','dropoff_zone','trips','avg_fare').toPandas())
    show_table(routes,'SPARK 10.9 — BUSIEST ROUTES'); save_table('routes',routes)
    # 10.10 Distance bands
    band=(F.when(F.col('dist')<1,'0-1 mi').when(F.col('dist')<3,'1-3 mi').when(F.col('dist')<5,'3-5 mi')
        .when(F.col('dist')<10,'5-10 mi').when(F.col('dist')<20,'10-20 mi').otherwise('20+ mi'))
    bands=(df.withColumn('band',band).groupBy('band').agg(F.count('*').alias('trips'),F.round(F.avg('fare'),2).alias('avg_fare'),
        F.round(F.avg('tip'),2).alias('avg_tip'),F.round(F.avg('dur'),1).alias('avg_min'),F.round(F.sum('fare')/F.sum('dist'),2).alias('fare_per_mile')).toPandas())
    order=['0-1 mi','1-3 mi','3-5 mi','5-10 mi','10-20 mi','20+ mi']; bands['band']=pd.Categorical(bands['band'],order,ordered=True)
    bands=bands.sort_values('band').reset_index(drop=True); show_table(bands,'SPARK 10.10 — DISTANCE BAND ANALYSIS'); save_table('bands',bands)
    # 10.11 Passenger count, speed and airport pickup
    passengers=df.groupBy('pax').agg(F.count('*').alias('trips'),F.round(F.avg('fare'),2).alias('avg_fare')).orderBy('pax').toPandas()
    speed=df.groupBy('hr').agg(F.round(F.avg(F.col('dist')/(F.col('dur')/60.0)),2).alias('avg_speed_mph')).orderBy('hr').toPandas()
    airports_map={1:'Newark Airport',132:'JFK Airport',138:'LaGuardia Airport'}
    airports=(df.filter(F.col('pu').isin(list(airports_map))).groupBy('pu').agg(F.count('*').alias('trips'),F.round(F.avg('fare'),2).alias('avg_fare'),
        F.round(F.avg('tip'),2).alias('avg_tip'),F.round(F.avg('dist'),2).alias('avg_dist_mi')).toPandas())
    airports['airport']=airports['pu'].map(airports_map)
    show_table(passengers,'SPARK 10.11 — PASSENGER COUNTS'); show_table(airports,'SPARK 10.11 — AIRPORT PICKUP ANALYSIS')
    save_table('passengers',passengers); save_table('speed',speed); save_table('airports',airports)
    # 10.12 Demand heatmap data
    heat=df.groupBy('dow','hr').count().toPandas().pivot(index='dow',columns='hr',values='count').reindex([2,3,4,5,6,7,1])
    heat.index=[DOW[i] for i in heat.index]; show_table(heat.iloc[:,:8],'SPARK 10.12 — DEMAND HEATMAP DATA (FIRST 8 HOURS)')
    save_table('heat',heat.reset_index(names='day'))
    print('\nApache Spark DataFrame analytics complete.')
finally:
    spark.stop()
