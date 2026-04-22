import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "campus-iot")
INTERVAL_SEC = int(os.getenv("PRODUCER_INTERVAL_SEC", "2"))

SENSORS = [
    {"id": "sensor_01", "room": "Lab A", "floor": "1"},
    {"id": "sensor_02", "room": "Lab B", "floor": "1"},
    {"id": "sensor_03", "room": "Aula 201", "floor": "2"},
    {"id": "sensor_04", "room": "Aula 202", "floor": "2"},
]

def generate_event(sensor: dict) -> dict:
    floor_bonus = 1.2 if sensor["floor"] == "2" else 0.0

    temperature_c = round(random.uniform(21.0, 31.5) + floor_bonus, 2)
    humidity_pct = round(random.uniform(35.0, 75.0), 2)

    co2_ppm = random.randint(420, 1400)
    if random.random() < 0.10:
        co2_ppm += random.randint(300, 900)

    occupancy = random.randint(0, 45)
    battery_pct = round(random.uniform(18.0, 100.0), 2)

    return {
        "sensor_id": sensor["id"],
        "room": sensor["room"],
        "floor": sensor["floor"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "temperature_c": temperature_c,
        "humidity_pct": humidity_pct,
        "co2_ppm": co2_ppm,
        "occupancy": occupancy,
        "battery_pct": battery_pct,
    }

def connect() -> KafkaProducer:
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",
                retries=3,
            )
            print(f"[PRODUCER] Connected to {KAFKA_BROKER}")
            return producer
        except NoBrokersAvailable:
            print("[PRODUCER] Waiting for Kafka...")
            time.sleep(5)

def main():
    producer = connect()
    print(f"[PRODUCER] Sending events to topic '{TOPIC}' every {INTERVAL_SEC}s")

    while True:
        for sensor in SENSORS:
            event = generate_event(sensor)
            producer.send(TOPIC, key=sensor["id"], value=event)
            print(f"[PRODUCER] -> {event}")
        producer.flush()
        time.sleep(INTERVAL_SEC)

if __name__ == "__main__":
    main()