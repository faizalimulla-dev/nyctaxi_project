# Databricks notebook source
from pyspark.sql.functions import col, lit, current_timestamp
from pyspark.sql.types import IntegerType, TimestampType
from datetime import datetime
from delta.tables import DeltaTable

# COMMAND ----------

df = spark.read.format('csv').load('/Volumes/nyctaxi/00_landing/data_sources/lookup/taxi_zone_lookup.csv', header=True)

# COMMAND ----------

df = df.select(
    col('LocationID').cast(IntegerType()).alias('location_id'),
    col('Borough').alias('borough'),
    col('Zone').alias('zone'),
    col('service_zone'),
    current_timestamp().alias('effective_date'),
    lit(None).cast(TimestampType()).alias('end_date')
)

# COMMAND ----------

endTimestamp = datetime.now()

# COMMAND ----------

dt = DeltaTable.forName(spark, 'nyctaxi.02_silver.taxi_zone_lookup')
df.createOrReplaceTempView('sv')
dt.toDF().createOrReplaceTempView('tv')

# COMMAND ----------

# locIdInSourceObjs = spark.sql('select sv.location_id from sv, tv where sv.location_id = tv.location_id').collect()
# locIdInSourceList = f"({','.join(map(str, [row.location_id for row in locIdInSourceObjs]))})"

# locIdInTargetObjs = spark.sql('select tv.location_id from sv, tv where tv.location_id = sv.location_id').collect()
# locIdInTargetList = f"({[row.location_id for row in locIdInTargetObjs]})"

# locIdWithNullEdObjs = spark.sql('select tv.location_id from sv, tv where tv.location_id = sv.location_id AND tv.end_date IS NULL').collect()
# locIdWithNullEdList = f"({[row.location_id for row in locIdWithNullEdObjs]})"

sourceLocIdObjs = spark.sql('select location_id from sv').collect()
sourceLocIdList = ','.join(map(str, [row.location_id for row in sourceLocIdObjs]))

targetLocIdObjs = spark.sql('select location_id from tv').collect()
targetLocIdList = ','.join(map(str, [row.location_id for row in targetLocIdObjs]))

# COMMAND ----------

type(sourceLocIdList)

# COMMAND ----------

dt.alias('t').merge(
    df.alias('s'),
    't.location_id = s.location_id AND t.end_date IS NULL AND (t.borough != s.borough OR t.zone != s.zone OR t.service_zone != s.service_zone)'
) .\
    whenMatchedUpdate(set={
        't.end_date': lit(endTimestamp).cast(TimestampType())
    }).\
        execute()

# COMMAND ----------

dt.alias('t').merge(
    df.alias('s'),
    f't.location_id NOT IN ({sourceLocIdList})'
).\
    whenMatchedUpdate(set={
        't.end_date': lit(endTimestamp).cast(TimestampType())
    }).\
        execute()

# COMMAND ----------

dt.alias('t').merge(
    df.alias('s'),
    f's.location_id NOT IN ({targetLocIdList})'
).\
    whenNotMatchedInsert(values={
        't.location_id': 's.location_id',
        't.borough': 's.borough',
        't.zone': 's.zone',
        't.service_zone': 's.service_zone',
        't.effective_date': current_timestamp(),
        't.end_date': lit(None).cast(TimestampType())
        }).\
        execute()

# COMMAND ----------

dt.alias('t').merge(
    df.alias('s'),
    f'NOT (t.location_id IN ({sourceLocIdList}) AND t.end_date IS NOT NULL)'
).\
    whenNotMatchedInsert(values={
        't.location_id': 's.location_id',
        't.borough': 's.borough',
        't.zone': 's.zone',
        't.service_zone': 's.service_zone',
        't.effective_date': current_timestamp(),
        't.end_date': lit(None).cast(TimestampType())
        }).\
        execute()