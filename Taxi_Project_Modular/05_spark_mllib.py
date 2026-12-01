#!/usr/bin/env python3
"""Train the regression and K-Means models, export feature importance and correlation."""
import pandas as pd
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator, ClusteringEvaluator
from pyspark.ml.clustering import KMeans
from taxi_common import *

spark=start_spark('BD_Taxi_Spark_MLlib')
try:
    df=read_clean_spark(spark); count=df.count()
    ml_rows=600_000; fraction=min(1.0,ml_rows/count)
    sample=df.select('fare','dist','dur','hr','dow','pax','tip').sample(False,fraction,seed=42).cache()
    features=['dist','dur','hr','dow','pax']
    assembled=VectorAssembler(inputCols=features,outputCol='features').transform(sample)
    train,test=assembled.randomSplit([0.8,0.2],seed=42)
    train_count=train.count(); test_count=test.count()
    print(f'ML sample rows: {sample.count():,} | train rows: {train_count:,} | test rows: {test_count:,}')
    specs={
      'Linear Regression':LinearRegression(featuresCol='features',labelCol='fare'),
      'Random Forest':RandomForestRegressor(featuresCol='features',labelCol='fare',numTrees=30,maxDepth=8,seed=42)
    }
    fitted={}; rows=[]
    import time
    for name,estimator in specs.items():
        start=time.time(); model=estimator.fit(train); elapsed=time.time()-start; fitted[name]=model
        pred=model.transform(test); row={'model':name,'train_time_s':round(elapsed,1)}
        for metric in ('rmse','mae','r2'):
            row[metric]=round(RegressionEvaluator(labelCol='fare',predictionCol='prediction',metricName=metric).evaluate(pred),3)
        rows.append(row)
    regression=pd.DataFrame(rows); show_table(regression,'SPARK MLlib — REGRESSION MODEL COMPARISON'); save_table('ml_regression',regression)
    rf=fitted['Random Forest']
    importance=pd.DataFrame({'feature':features,'importance':rf.featureImportances.toArray()}).sort_values('importance',ascending=False)
    show_table(importance,'SPARK MLlib — RANDOM FOREST FEATURE IMPORTANCE'); save_table('feature_importance',importance)
    # K-Means clustering, preserving the original four-cluster setup.
    vec=VectorAssembler(inputCols=['dist','dur','fare','tip'],outputCol='raw').transform(sample)
    scaled=StandardScaler(inputCol='raw',outputCol='scaled',withMean=True,withStd=True).fit(vec).transform(vec)
    model=KMeans(k=4,seed=42,featuresCol='scaled').fit(scaled); clustered=model.transform(scaled)
    silhouette=ClusteringEvaluator(featuresCol='scaled').evaluate(clustered)
    print('K-Means silhouette score:',round(silhouette,3))
    clusters=(clustered.groupBy('prediction').agg(F.count('*').alias('trips'),F.round(F.avg('dist'),2).alias('avg_dist'),
        F.round(F.avg('dur'),1).alias('avg_min'),F.round(F.avg('fare'),2).alias('avg_fare'),F.round(F.avg('tip'),2).alias('avg_tip'))
        .orderBy('prediction').toPandas())
    show_table(clusters,'SPARK MLlib — K-MEANS CLUSTERS'); save_table('clusters',clusters)
    # Correlation matrix on up to 200,000 sampled records.
    corr=sample.select('fare','dist','dur','tip','hr').limit(200000).toPandas().corr().round(3)
    show_table(corr,'SPARK — CORRELATION MATRIX'); save_table('corr',corr.reset_index(names='variable'))
    print('\nSpark MLlib and correlation stage complete.')
finally: spark.stop()
