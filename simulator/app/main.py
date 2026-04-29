import json
import os
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "iot.raw")
MACHINES = os.getenv("MACHINES", "machine-01,machine-02").split(",")
EMIT_INTERVAL_SECONDS = float(os.getenv("EMIT_INTERVAL_SECONDS", "1.0"))

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})


def generate_payload(machine_id: str):
    anomaly = random.random() < 0.1
    base = {
        "machine_id": machine_id,
        "ts": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "temperature": round(random.normalvariate(72, 3), 2),
        "vibration": round(random.normalvariate(2.0, 0.3), 2),
        "production_speed": round(random.normalvariate(120, 8), 2),
        "energy_consumption": round(random.normalvariate(45, 4), 2),
        "error_code": None,
    }
    if anomaly:
        mode = random.choice(["temperature", "vibration", "speed", "energy", "error"])
        if mode == "temperature":
            base["temperature"] = round(random.uniform(92, 110), 2)
        elif mode == "vibration":
            base["vibration"] = round(random.uniform(4.5, 7.5), 2)
        elif mode == "speed":
            base["production_speed"] = round(random.uniform(60, 80), 2)
        elif mode == "energy":
            base["energy_consumption"] = round(random.uniform(65, 90), 2)
        else:
            base["error_code"] = random.choice(["E101", "E201", "E404"])
    return base


if __name__ == "__main__":
    print("[simulator] Iniciado")
    while True:
        for machine in MACHINES:
            payload = generate_payload(machine)
            producer.produce(RAW_TOPIC, key=machine, value=json.dumps(payload).encode("utf-8"))
            print(f"[simulator] enviado: {payload}")
        producer.flush()
        time.sleep(EMIT_INTERVAL_SECONDS)
