import json
import os
import time
from datetime import datetime

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "campus-iot")
INFLUX_URL = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "")
INFLUX_ORG = os.getenv("INFLUX_ORG", "")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "")

def validate(event: dict) -> bool:
    required = [
        "sensor_id",
        "room",
        "floor",
        "timestamp",
        "temperature_c",
        "humidity_pct",
        "co2_ppm",
        "occupancy",
        "battery_pct",
    ]

    if not all(field in event for field in required):
        return False

    try:
        temperature_c = float(event["temperature_c"])
        humidity_pct = float(event["humidity_pct"])
        co2_ppm = int(event["co2_ppm"])
        occupancy = int(event["occupancy"])
        battery_pct = float(event["battery_pct"])
    except (TypeError, ValueError):
        return False

    if not (-10 <= temperature_c <= 60):
        return False
    if not (0 <= humidity_pct <= 100):
        return False
    if not (250 <= co2_ppm <= 5000):
        return False
    if not (0 <= occupancy <= 100):
        return False
    if not (0 <= battery_pct <= 100):
        return False

    return True

def transform(event: dict) -> dict:
    temperature_c = round(float(event["temperature_c"]), 2)
    humidity_pct = round(float(event["humidity_pct"]), 2)
    co2_ppm = int(event["co2_ppm"])
    occupancy = int(event["occupancy"])
    battery_pct = round(float(event["battery_pct"]), 2)
    temperature_f = round((temperature_c * 9 / 5) + 32, 2)

    if co2_ppm > 1400 or temperature_c > 31 or battery_pct < 20:
        alert = "critical"
    elif co2_ppm > 1000 or temperature_c > 28:
        alert = "warning"
    else:
        alert = "normal"

    if 20 <= temperature_c <= 27 and 30 <= humidity_pct <= 60 and co2_ppm <= 1000:
        comfort_status = "good"
    elif co2_ppm > 1400 or temperature_c > 31:
        comfort_status = "poor"
    else:
        comfort_status = "fair"

    if occupancy >= 30:
        occupancy_band = "high"
    elif occupancy >= 10:
        occupancy_band = "medium"
    else:
        occupancy_band = "low"

    event["temperature_c"] = temperature_c
    event["humidity_pct"] = humidity_pct
    event["co2_ppm"] = co2_ppm
    event["occupancy"] = occupancy
    event["battery_pct"] = battery_pct
    event["temperature_f"] = temperature_f
    event["alert"] = alert
    event["comfort_status"] = comfort_status
    event["occupancy_band"] = occupancy_band
    return event

def to_influx_point(event: dict) -> Point:
    event_time = datetime.fromisoformat(event["timestamp"])

    return (
        Point("iot_environment")
        .tag("sensor_id", event["sensor_id"])
        .tag("room", event["room"])
        .tag("floor", event["floor"])
        .tag("alert", event["alert"])
        .tag("comfort_status", event["comfort_status"])
        .tag("occupancy_band", event["occupancy_band"])
        .field("temperature_c", float(event["temperature_c"]))
        .field("temperature_f", float(event["temperature_f"]))
        .field("humidity_pct", float(event["humidity_pct"]))
        .field("co2_ppm", int(event["co2_ppm"]))
        .field("occupancy", int(event["occupancy"]))
        .field("battery_pct", float(event["battery_pct"]))
        .time(event_time, WritePrecision.NS)
    )

def connect_kafka():
    while True:
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                group_id="processor-group",
                auto_offset_reset="latest",
            )
            print("[CONSUMER] Connected to Kafka")
            return consumer
        except NoBrokersAvailable:
            print("[CONSUMER] Waiting for Kafka...")
            time.sleep(5)

def connect_influx():
    while True:
        try:
            client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
            client.ping()
            print("[CONSUMER] Connected to InfluxDB")
            return client.write_api(write_options=SYNCHRONOUS)
        except Exception as exc:
            print(f"[CONSUMER] Waiting for InfluxDB... ({exc})")
            time.sleep(5)

def main():
    consumer = connect_kafka()
    write_api = connect_influx()
    processed = 0

    for msg in consumer:
        event = msg.value

        if not validate(event):
            print(f"[CONSUMER] Invalid event discarded: {event}")
            continue

        event = transform(event)
        point = to_influx_point(event)
        write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)

        processed += 1
        print(
            f"[CONSUMER] [{processed}] {event['sensor_id']} "
            f"room={event['room']} alert={event['alert']} comfort={event['comfort_status']}"
        )

if __name__ == "__main__":
    main()