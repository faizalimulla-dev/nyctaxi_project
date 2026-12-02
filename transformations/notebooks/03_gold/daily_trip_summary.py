# Databricks notebook source
from pyspark.sql.functions import sum, avg, count, min, max, col, round
import sys
import os

sysAppendDirPath = os.path.join(os.getcwd(), '../..')
sys.path.append(sysAppendDirPath)
from modules.utils.dateTimeProcesses import getCurrMonthsAgoNthDate

# COMMAND ----------

df = spark.read.table('nyctaxi.02_silver.yellow_trips_enriched')

# COMMAND ----------

target_months_first_day = getCurrMonthsAgoNthDate(monthsAgo=17, dayNumber=1)

# COMMAND ----------

df = df.filter(df.tpep_pickup_datetime >= target_months_first_day)

# COMMAND ----------

df = df.groupBy(df.tpep_pickup_datetime.cast('date').alias('pickup_date')).agg(
    count('*').alias('total_trips'),
    round(avg(df.passenger_count),1).alias('average_passengers'),
    round(avg(df.trip_distance),1).alias('average_distance'),
    round(avg(df.fare_amount), 2).alias('average_fare_per_trip'),
    max(df.fare_amount).alias('max_fare'),
    min(df.fare_amount).alias('min_fare'),
    round(sum(df.total_amount), 2).alias('total_revenue')
    )

# COMMAND ----------

df.createOrReplaceTempView('dfv')

spark.sql('''
            insert into nyctaxi.`03_gold`.daily_trip_summary
            select * from dfv
        ''')