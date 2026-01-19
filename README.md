Dagster Weather ETL Pipeline
Overview

This is a minimal Dagster pipeline demonstrating assets and dependencies in a simple ETL workflow.

The pipeline reads weather data, cleans it, stores it in a DuckDB table, and produces daily summaries by city.

Even in this minimal form, it showcases the core Dagster concept of assets and dependency-driven pipelines.

raw_weather_data
        ↓
cleaned_weather_data
        ↓
weather_table
        ↓
daily_city_summary