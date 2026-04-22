# Real-Time Data Streaming Pipeline

## Domain
Real-time environmental monitoring for classrooms/labs.

## Architecture
Python Producer -> Kafka -> Python Consumer/ETL -> InfluxDB -> Plotly Dash

## JSON Schema
- sensor_id: string
- room: string
- floor: string
- timestamp: ISO datetime
- temperature_c: float
- humidity_pct: float
- co2_ppm: int
- occupancy: int
- battery_pct: float

## ETL Logic
- validation of required fields and numeric ranges
- computed fields: temperature_f, comfort_status, occupancy_band
- anomaly detection: alert = normal / warning / critical

## Run
docker compose up --build

## Dashboard
Open http://localhost:8050