import pandas as pd
from dagster import asset

import duckdb

DUCKDB_PATH = "data/weather.duckdb"

@asset
def raw_weather_data():
    return pd.read_csv("data/weather_data.csv")


@asset
def cleaned_weather_data(raw_weather_data: pd.DataFrame):
    df = raw_weather_data.copy()
    df["date"] = pd.to_datetime(df["date"])
    return df


@asset
def weather_table(cleaned_weather_data: pd.DataFrame):
    """
    Persist cleaned data into DuckDB
    """
    with duckdb.connect(DUCKDB_PATH) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS weather (
                date DATE,
                city VARCHAR,
                temperature_c DOUBLE,
                humidity INTEGER,
                wind_kph INTEGER
            )
        """)
        conn.execute("DELETE FROM weather")
        conn.execute("INSERT INTO weather SELECT * FROM cleaned_weather_data")

    return "weather table loaded"


@asset(deps=[weather_table])
def daily_city_summary():
    with duckdb.connect(DUCKDB_PATH) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS daily_city_summary AS
            SELECT
                date,
                city,
                AVG(temperature_c) AS avg_temp
            FROM weather
            GROUP BY date, city
        """)
    return "summary created"
