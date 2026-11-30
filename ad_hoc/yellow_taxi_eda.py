# Databricks notebook source
from pyspark.sql.functions import sum, max, first, count

# COMMAND ----------

df = spark.read.table('nyctaxi.02_silver.yellow_trips_enriched')

# COMMAND ----------

df_max_rev = df.groupBy('vendor').agg(sum('total_amount').alias('revenue'))
max_rev_value = df_max_rev.agg(max(df_max_rev.revenue)).first()[0]
df_max_rev = df_max_rev.select('vendor', 'revenue').where(df_max_rev.revenue == max_rev_value)
df_max_rev.display()

# COMMAND ----------

df_most_popbor = df.groupby('pu_borough').agg(count('*').alias('trip_count'))
max_popbor_value = df_most_popbor.agg(max(df_most_popbor.trip_count)).first()[0]
df_most_popbor = df_most_popbor.select('pu_borough', 'trip_count').where(df_most_popbor.trip_count == max_popbor_value)
df_most_popbor.display()

# COMMAND ----------

df_most_borbor = df.where(df.pu_borough == df.do_borough).groupBy(df.pu_borough.alias('same_borough_journey')).agg(count('*').alias('trip_count'))
most_borbor_value = df_most_borbor.agg(max(df_most_borbor.trip_count)).first()[0]
df_most_borbor = df_most_borbor.select('same_borough_journey', 'trip_count').where(df_most_borbor.trip_count == most_borbor_value)
df_most_borbor.display()

# COMMAND ----------

spark.read.table('nyctaxi.03_gold.daily_trip_summary').display()