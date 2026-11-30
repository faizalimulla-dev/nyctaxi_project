# Databricks notebook source
import urllib.request
import shutil
import os

urlZone = 'https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv'

response_zone = urllib.request.urlopen(urlZone)

dir_path_zone = '/Volumes/nyctaxi/00_landing/data_sources/lookup'

os.makedirs(dir_path_zone, exist_ok=True)

local_path_zone = f'{dir_path_zone}/taxi_zone_lookup.csv'

with open(local_path_zone, 'wb') as f_zone:
    shutil.copyfileobj(response_zone, f_zone)