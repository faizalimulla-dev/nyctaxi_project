# Databricks notebook source
import urllib.request
import shutil
import os
from datetime import date
from dateutil.relativedelta import relativedelta

try:
    target_months_ago = date.today() - relativedelta(months=16)
    targetDate = target_months_ago.strftime('%Y-%m')

    url = f'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{targetDate}.parquet'

    dir_path = f'/Volumes/nyctaxi/00_landing/data_sources/nyctaxi_yellow/{targetDate}'

    local_path = f'{dir_path}/yellow_tripdata_{targetDate}.parquet'

    dbutils.fs.ls(local_path)
    dbutils.jobs.taskValues.set(key='continueDownstream', value='no')
    print(f'Yellow Trips file already downloaded.  Aborting download tasks.')

except:
    try:
            os.makedirs(dir_path, exist_ok=True)
    
            response = urllib.request.urlopen(url)

            with open(local_path, 'wb') as f:
                shutil.copyfileobj(response, f)
            
            dbutils.jobs.taskValues.set(key='continueDownstream', value='yes')

    except Exception as e:
        dbutils.jobs.taskValues.set(key='continueDownstream', value='no')
        print(f'Yellow Trips file download failed: {str(e)}')