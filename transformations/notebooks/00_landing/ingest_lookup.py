# Databricks notebook source
import sys
import os
from modules.downloader.fileDownloader import downFromUrl

sysAppendDirPath = os.path.join(os.getcwd(), '../..')
sys.path.append(sysAppendDirPath)

dirPath = '/Volumes/nyctaxi/00_landing/data_sources/lookup'

try:    
    downFromUrl(
        url='https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv',
        dirPath=dirPath,
        fileName='taxi_zone_lookup.csv'
        )

    dbutils.jobs.taskValues.set(key='continueDownstream', value='yes')

except Exception as e:
    dbutils.jobs.taskValues.set(key='continueDownstream', value='no')
    print(f'Taxi Zone file download failed: {str(e)}')