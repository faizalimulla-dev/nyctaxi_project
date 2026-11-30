# Databricks notebook source
from pyspark.sql.functions import current_timestamp
from datetime import date
from dateutil.relativedelta import relativedelta

target_months_ago = date.today() - relativedelta(months=16)
targetDate = target_months_ago.strftime('%Y-%m')

df = spark.read.format('parquet').load(f'/Volumes/nyctaxi/00_landing/data_sources/nyctaxi_yellow/{targetDate}/*')

df = df.withColumn('processed_timestamp', current_timestamp())

df.write.mode('append').saveAsTable('nyctaxi.01_bronze.yellow_trips_raw')