# Databricks notebook source
import sys
import os
from modules.downloader.fileDownloader import downFromUrl
from datetime import date
from dateutil.relativedelta import relativedelta

sysAppendDirPath = os.path.join(os.getcwd(), '../..')
sys.path.append(sysAppendDirPath)

target_months_ago = date.today() - relativedelta(months=16)
targetDate = target_months_ago.strftime('%Y-%m')

url = f'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{targetDate}.parquet'

dir_path = f'/Volumes/nyctaxi/00_landing/data_sources/nyctaxi_yellow/{targetDate}'

local_path = f'{dir_path}/yellow_tripdata_{targetDate}.parquet'

try:
    dbutils.fs.ls(local_path)
    dbutils.jobs.taskValues.set(key='continueDownstream', value='no')
    print(f'Yellow Trips file already downloaded.  Aborting download tasks.')

except:
    try:
            downFromUrl(url=url,
                        dirPath=dir_path,
                        fileName=f'yellow_tripdata_{targetDate}.parquet'
                        )
            
            dbutils.jobs.taskValues.set(key='continueDownstream', value='yes')

    except Exception as e:
        dbutils.jobs.taskValues.set(key='continueDownstream', value='no')
        print(f'Yellow Trips file download failed: {str(e)}')