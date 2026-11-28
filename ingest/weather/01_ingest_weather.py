# Databricks notebook source
from ingest.weather.extract import fetch_weather
from ingest.weather.load import save_raw_weather

TEST_AIRPORTS = [
    ("ATL", 33.6367, -84.428101),
    ("JFK", 40.639447, -73.779317),
    ("LAX", 33.942501, -118.407997),
]

for iata_code, latitude, longitude in TEST_AIRPORTS:
    raw_text = fetch_weather(latitude, longitude)
    path = save_raw_weather(iata_code, raw_text)
