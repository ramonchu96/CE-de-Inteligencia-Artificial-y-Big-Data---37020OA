import json
import os
import time
from datetime import datetime, timezone
from io import BytesIO

import boto3
import numpy as np
import tensorflow as tf
from botocore.client import Config
from cassandra.cluster import Cluster
from confluent_kafka import Consumer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "iot.raw")
CASSANDRA_HOSTS = os.getenv("CASSANDRA_HOSTS", "cassandra").split(",")
CASSANDRA_PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "smartmanutech")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin")
S3_BUCKET = os.getenv("S3_BUCKET", "iot-historical")
S3_REGION = os.getenv("S3_REGION", "us-east-1")


class AnomalyDetector:
    def __init__(self):
        self.model = self._build_model()
        self.threshold = 0.03

    def _build_model(self):
        tf.random.set_seed(42)
        model = tf.keras.Sequential(
            [
                tf.keras.layers.Input(shape=(4,)),
                tf.keras.layers.Dense(8, activation="relu"),
                tf.keras.layers.Dense(4, activation="linear"),
            ]
        )
        model.compile(optimizer="adam", loss="mse")

        normal_samples = np.random.normal(
            loc=[70, 2.1, 120, 45],
            scale=[4, 0.4, 12, 5],
            size=(1500, 4),
        ).astype(np.float32)
        model.fit(normal_samples, normal_samples, epochs=18, batch_size=32, verbose=0)
        return model

    def score(self, vector):
        x = np.array([vector], dtype=np.float32)
        reconstructed = self.model.predict(x, verbose=0)
        mse = float(np.mean((x - reconstructed) ** 2))
        is_anomaly = mse > self.threshold
        return mse, is_anomaly


class ProcessorApp:
    def __init__(self):
        self.detector = AnomalyDetector()
        self.cluster = Cluster(CASSANDRA_HOSTS, port=CASSANDRA_PORT)
        self.session = self.cluster.connect(CASSANDRA_KEYSPACE)
        self.consumer = Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "group.id": "smartmanutech-processor",
                "auto.offset.reset": "earliest",
            }
        )
        self.consumer.subscribe([RAW_TOPIC])
        self.s3 = boto3.client(
            "s3",
            endpoint_url=S3_ENDPOINT,
            aws_access_key_id=S3_ACCESS_KEY,
            aws_secret_access_key=S3_SECRET_KEY,
            region_name=S3_REGION,
            config=Config(signature_version="s3v4"),
        )

    def persist_metric(self, payload, anomaly_score, is_anomaly):
        ts = datetime.fromisoformat(payload["ts"].replace("Z", "+00:00"))
        event_date = ts.date()
        error_code = payload.get("error_code")
        self.session.execute(
            """
            INSERT INTO machine_metrics (
                machine_id, event_date, ts, temperature, vibration, production_speed,
                energy_consumption, error_code, anomaly_score, is_anomaly
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                payload["machine_id"],
                event_date,
                ts,
                float(payload["temperature"]),
                float(payload["vibration"]),
                float(payload["production_speed"]),
                float(payload["energy_consumption"]),
                error_code,
                anomaly_score,
                is_anomaly,
            ),
        )
        self.session.execute(
            """
            INSERT INTO machine_status (
                machine_id, ts, status, anomaly_score, temperature, vibration,
                production_speed, energy_consumption, error_code
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                payload["machine_id"],
                ts,
                "ANOMALY" if is_anomaly else "NORMAL",
                anomaly_score,
                float(payload["temperature"]),
                float(payload["vibration"]),
                float(payload["production_speed"]),
                float(payload["energy_consumption"]),
                error_code,
            ),
        )

    def persist_raw_s3(self, payload):
        ts = datetime.fromisoformat(payload["ts"].replace("Z", "+00:00"))
        key = f"raw/year={ts.year}/month={ts.month:02d}/day={ts.day:02d}/{payload['machine_id']}-{ts.strftime('%H%M%S%f')}.json"
        body = json.dumps(payload).encode("utf-8")
        self.s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json")

    def run(self):
        print("[processor] Iniciado")
        while True:
            msg = self.consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[processor] Kafka error: {msg.error()}")
                continue

            payload = json.loads(msg.value().decode("utf-8"))
            vector = [
                float(payload["temperature"]),
                float(payload["vibration"]),
                float(payload["production_speed"]),
                float(payload["energy_consumption"]),
            ]
            anomaly_score, is_anomaly = self.detector.score(vector)
            if payload.get("error_code"):
                is_anomaly = True
                anomaly_score = max(anomaly_score, 0.99)

            self.persist_metric(payload, anomaly_score, is_anomaly)
            self.persist_raw_s3(payload)
            print(
                f"[processor] {payload['machine_id']} | temp={payload['temperature']} vib={payload['vibration']} score={anomaly_score:.4f} anomaly={is_anomaly}"
            )


if __name__ == "__main__":
    app = ProcessorApp()
    app.run()
