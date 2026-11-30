# Databricks notebook source
import urllib.request
import shutil
import os

try:
    url = 'https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv'

    response = urllib.request.urlopen(url)

    dirPath = '/Volumes/nyctaxi/00_landing/data_sources/lookup/'

    os.makedirs(dirPath, exist_ok=True)

    with open(f'{dirPath}/taxi_zone_lookup.csv', 'wb') as f:
        shutil.copyfileobj(response, f)
    
    dbutils.jobs.taskValues.set(key='continueDownstream', value='yes')

except Exception as e:
    dbutils.jobs.taskValues.set(key='continueDownstream', value='no')
    print(f'Taxi Zone file download failed: {str(e)}')