# Databricks notebook source
from pyspark.sql.functions import min, max, when, col, timestamp_diff
from datetime import date
import sys
import os

sysAppendDirPath = os.path.join(os.getcwd(), '../..')
sys.path.append(sysAppendDirPath)
from modules.utils.dateTimeProcesses import getCurrMonthsAgoNthDate

# COMMAND ----------

df = spark.read.table('nyctaxi.01_bronze.yellow_trips_raw')

# COMMAND ----------

target_months_first_day = getCurrMonthsAgoNthDate(monthsAgo=16, dayNumber=1)

# COMMAND ----------

df = df.filter(df.tpep_pickup_datetime >= target_months_first_day)

# COMMAND ----------

df = df.select(
    when(col('VendorID') == 1, 'Creative Mobile Technologies, LLC').\
        when(col('VendorID') == 2, 'Curb Mobility, LLC').\
            when(col('VendorID') == 6, 'Myle Technologies Inc').\
                when(col('VendorID') == 7, 'Helix').\
                    otherwise('Unknown').\
                    alias('vendor'),
    
    'tpep_pickup_datetime',

    'tpep_dropoff_datetime',

    timestamp_diff('MINUTE', 'tpep_pickup_datetime', 'tpep_dropoff_datetime').alias('trip_duration'),

    'passenger_count',

    'trip_distance',

    when(col('RatecodeID') == 1, 'Standard Rate').\
        when(col('RatecodeID') == 2, 'JFK').\
            when(col('RatecodeID') == 3, 'Newark').\
                when(col('RatecodeID') == 4, 'Nassau or Westchester').\
                    when(col('RatecodeID') == 5, 'Negotiated Fare').\
                        when(col('RatecodeID') == 6, 'Group Ride').\
                            otherwise('Unknown').\
                                alias('rate_type'),
    
    'store_and_fwd_flag',

    col('PULocationID').alias('pu_location_id'),
    
    col('DOLocationID').alias('do_location_id'),

    when(col('payment_type') == 0, 'Flex Fare trip').\
        when(col('payment_type') == 1, 'Credit card').\
            when(col('payment_type') == 2, 'Cash').\
                when(col('payment_type') == 3, 'No charge').\
                    when(col('payment_type') == 4, 'Dispute').\
                        when(col('payment_type') == 6, 'Voided trip').\
                            otherwise('Unkown').\
                                alias('payment_type'),
    
    'fare_amount',

    'extra',

    'mta_tax',

    'tolls_amount',

    'improvement_surcharge',

    'total_amount',

    'congestion_surcharge',

    col('Airport_fee').alias('airport_fee'),

    'cbd_congestion_fee',

    'processed_timestamp'
)

# COMMAND ----------

df.write.mode('append').saveAsTable('nyctaxi.02_silver.yellow_trips_cleansed')