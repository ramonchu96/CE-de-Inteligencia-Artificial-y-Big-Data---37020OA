import os
import time
from datetime import datetime, timedelta, timezone
from typing import List, Optional

import boto3
from botocore.client import Config
from cassandra.cluster import Cluster
from cassandra.query import dict_factory
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

APP_NAME = os.getenv("APP_NAME", "SmartManuTech API")
CASSANDRA_HOSTS = os.getenv("CASSANDRA_HOSTS", "cassandra").split(",")
CASSANDRA_PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "smartmanutech")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin")
S3_BUCKET = os.getenv("S3_BUCKET", "iot-historical")
S3_REGION = os.getenv("S3_REGION", "us-east-1")

app = FastAPI(title=APP_NAME, version="1.0.0")

cluster = None
session = None

s3 = boto3.client(
    "s3",
    endpoint_url=S3_ENDPOINT,
    aws_access_key_id=S3_ACCESS_KEY,
    aws_secret_access_key=S3_SECRET_KEY,
    region_name=S3_REGION,
    config=Config(signature_version="s3v4"),
)


class MachineMetric(BaseModel):
    machine_id: str
    ts: datetime
    temperature: float
    vibration: float
    production_speed: float
    energy_consumption: float
    error_code: Optional[str] = None
    anomaly_score: float
    is_anomaly: bool


class MachineStatus(BaseModel):
    machine_id: str
    ts: datetime
    status: str
    anomaly_score: float
    temperature: float
    vibration: float
    production_speed: float
    energy_consumption: float
    error_code: Optional[str] = None


def init_cassandra(max_retries: int = 30, delay_seconds: int = 5):
    global cluster, session

    last_error = None

    for attempt in range(1, max_retries + 1):
        try:
            print(f"[Cassandra] Intento {attempt}/{max_retries}...")

            cluster = Cluster(CASSANDRA_HOSTS, port=CASSANDRA_PORT)
            temp_session = cluster.connect()
            temp_session.row_factory = dict_factory

            temp_session.execute(f"""
                CREATE KEYSPACE IF NOT EXISTS {CASSANDRA_KEYSPACE}
                WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': '1'}}
            """)

            temp_session.set_keyspace(CASSANDRA_KEYSPACE)

            temp_session.execute("""
                CREATE TABLE IF NOT EXISTS machine_status (
                    machine_id text PRIMARY KEY,
                    ts timestamp,
                    status text,
                    anomaly_score double,
                    temperature double,
                    vibration double,
                    production_speed double,
                    energy_consumption double,
                    error_code text
                )
            """)

            temp_session.execute("""
                CREATE TABLE IF NOT EXISTS machine_metrics (
                    machine_id text,
                    event_date date,
                    ts timestamp,
                    temperature double,
                    vibration double,
                    production_speed double,
                    energy_consumption double,
                    error_code text,
                    anomaly_score double,
                    is_anomaly boolean,
                    PRIMARY KEY ((machine_id, event_date), ts)
                ) WITH CLUSTERING ORDER BY (ts DESC)
            """)

            session = temp_session
            print("[Cassandra] Conexión OK y esquema listo.")
            return

        except Exception as exc:
            last_error = exc
            print(f"[Cassandra] No disponible todavía: {exc}")
            time.sleep(delay_seconds)

    raise RuntimeError(f"No se pudo conectar a Cassandra: {last_error}")


def get_session():
    if session is None:
        raise HTTPException(status_code=503, detail="Cassandra todavía no está disponible")
    return session


@app.on_event("startup")
def startup_event():
    init_cassandra()


@app.on_event("shutdown")
def shutdown_event():
    global cluster
    if cluster is not None:
        cluster.shutdown()


@app.get("/")
def root():
    return {
        "message": "SmartManuTech API running",
        "docs": "/docs",
        "services": ["kafka", "cassandra", "minio", "fastapi", "tensorflow"],
    }


@app.get("/health")
def health():
    return {"status": "ok", "service": APP_NAME}


@app.get("/health/db")
def health_db():
    try:
        db = get_session()
        db.execute("SELECT key FROM system.local")
        return {"status": "ok", "db": "cassandra"}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Cassandra no disponible: {exc}")


@app.get("/machines/status", response_model=List[MachineStatus])
def get_machine_status():
    db = get_session()
    rows = db.execute("SELECT * FROM machine_status")
    return list(rows)


@app.get("/machines/{machine_id}/metrics", response_model=List[MachineMetric])
def get_machine_metrics(
    machine_id: str,
    date: Optional[str] = Query(default=None, description="Fecha YYYY-MM-DD"),
    limit: int = Query(default=50, le=500),
):
    db = get_session()

    if date is None:
        event_date = datetime.now(timezone.utc).date()
    else:
        try:
            event_date = datetime.strptime(date, "%Y-%m-%d").date()
        except ValueError:
            raise HTTPException(status_code=400, detail="Formato de fecha inválido. Usa YYYY-MM-DD")

    query = """
        SELECT machine_id, ts, temperature, vibration, production_speed, energy_consumption,
               error_code, anomaly_score, is_anomaly
        FROM machine_metrics
        WHERE machine_id = %s AND event_date = %s
        LIMIT %s
    """
    rows = db.execute(query, (machine_id, event_date, limit))
    return list(rows)


@app.get("/anomalies/recent")
def get_recent_anomalies(hours: int = Query(default=24, ge=1, le=168)):
    db = get_session()

    since = datetime.now(timezone.utc) - timedelta(hours=hours)
    rows = db.execute("SELECT * FROM machine_status")
    results = []

    for row in rows:
        ts = row["ts"].replace(tzinfo=timezone.utc) if row["ts"].tzinfo is None else row["ts"]
        if row["status"] == "ANOMALY" and ts >= since:
            results.append({
                "machine_id": row["machine_id"],
                "ts": row["ts"],
                "temperature": row["temperature"],
                "vibration": row["vibration"],
                "production_speed": row["production_speed"],
                "energy_consumption": row["energy_consumption"],
                "error_code": row["error_code"],
                "anomaly_score": row["anomaly_score"],
                "is_anomaly": True,
            })

    results.sort(key=lambda x: x["ts"], reverse=True)
    return results[:200]


@app.get("/historical/files")
def list_historical_files(prefix: str = "raw/"):
    response = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix)
    contents = response.get("Contents", [])
    return {
        "bucket": S3_BUCKET,
        "count": len(contents),
        "files": [
            {
                "key": item["Key"],
                "size": item["Size"],
                "last_modified": item["LastModified"].isoformat(),
            }
            for item in contents
        ],
    }


@app.get("/powerbi/summary")
def powerbi_summary():
    db = get_session()
    rows = db.execute("SELECT * FROM machine_status")
    items = list(rows)
    total = len(items)
    anomalies = sum(1 for x in items if x["status"] == "ANOMALY")
    avg_temp = round(sum(x["temperature"] for x in items) / total, 2) if total else 0
    avg_vibration = round(sum(x["vibration"] for x in items) / total, 2) if total else 0

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "machines_monitored": total,
        "machines_with_anomaly": anomalies,
        "avg_temperature": avg_temp,
        "avg_vibration": avg_vibration,
        "status_breakdown": {
            "normal": sum(1 for x in items if x["status"] == "NORMAL"),
            "anomaly": anomalies,
        },
    }