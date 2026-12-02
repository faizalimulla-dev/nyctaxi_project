# Databricks notebook source
import sys
import os
from pyspark.sql.functions import col

# COMMAND ----------

sysAppendDirPath = os.path.join(os.getcwd(), '../..')
sys.path.append(sysAppendDirPath)
from modules.utils.dateTimeProcesses import getCurrMonthsAgoNthDate
target_months_first_day = getCurrMonthsAgoNthDate(monthsAgo=16, dayNumber=1)

# COMMAND ----------

dfTrips = spark.read.table('nyctaxi.02_silver.yellow_trips_cleansed').\
    filter(col('tpep_pickup_datetime') >= target_months_first_day)

# COMMAND ----------

dfZones = spark.read.table('nyctaxi.02_silver.taxi_zone_lookup')

# COMMAND ----------

dfJoin1 = dfTrips.join(dfZones, dfTrips.pu_location_id == dfZones.location_id, 'left').select(
    dfTrips.vendor,
    dfTrips.tpep_pickup_datetime,
    dfTrips.tpep_dropoff_datetime,
    dfTrips.trip_duration,
    dfTrips.passenger_count,
    dfTrips.trip_distance,
    dfTrips.rate_type,
    dfZones.borough.alias('pu_borough'),
    dfZones.zone.alias('pu_zone'),
    dfTrips.do_location_id,
    dfTrips.payment_type,
    dfTrips.fare_amount,
    dfTrips.extra,
    dfTrips.mta_tax,
    dfTrips.tolls_amount,
    dfTrips.improvement_surcharge,
    dfTrips.total_amount,
    dfTrips.congestion_surcharge,
    dfTrips.airport_fee,
    dfTrips.cbd_congestion_fee,
    dfTrips.processed_timestamp
)

# COMMAND ----------

dfJoin2 = dfJoin1.join(dfZones, dfJoin1.do_location_id == dfZones.location_id, 'left').select(
    dfJoin1.vendor,
    dfJoin1.tpep_pickup_datetime,
    dfJoin1.tpep_dropoff_datetime,
    dfJoin1.trip_duration,
    dfJoin1.passenger_count,
    dfJoin1.trip_distance,
    dfJoin1.rate_type,
    dfJoin1.pu_borough,
    dfZones.borough.alias('do_borough'),
    dfJoin1.pu_zone,
    dfZones.zone.alias('do_zone'),
    dfJoin1.payment_type,
    dfJoin1.fare_amount,
    dfJoin1.extra,
    dfJoin1.mta_tax,
    dfJoin1.tolls_amount,
    dfJoin1.improvement_surcharge,
    dfJoin1.total_amount,
    dfJoin1.congestion_surcharge,
    dfJoin1.airport_fee,
    dfJoin1.cbd_congestion_fee,
    dfJoin1.processed_timestamp
)

# COMMAND ----------

dfJoin2.write.mode('append').saveAsTable('nyctaxi.02_silver.yellow_trips_enriched')