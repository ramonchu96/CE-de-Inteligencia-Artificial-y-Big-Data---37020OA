# SmartManuTech Big Data IoT Platform

Proyecto completo de ejemplo para la asignatura **Big Data Aplicado**, orientado al caso de uso de **SmartManuTech**: monitorización IoT de líneas de producción, detección de anomalías en tiempo real y exposición de métricas mediante API para posterior consumo desde **Power BI**.

## Qué incluye

- **Apache Kafka** para ingesta de eventos IoT en streaming.
- **Simulador IoT** en Python que genera datos de máquinas.
- **Procesador en tiempo real** en Python que consume Kafka, calcula anomalías y persiste resultados.
- **TensorFlow** para un modelo básico de detección de anomalías basado en reconstrucción.
- **Cassandra** para almacenar métricas procesadas y estado actual por máquina.
- **MinIO** como almacenamiento compatible con S3 dentro de Docker.
- **FastAPI** para exponer métricas, anomalías y resúmenes.
- **Documentación técnica** de arquitectura y guía de uso.

## Arquitectura

```text
Sensores / Simulador IoT
          |
          v
       Apache Kafka  --->  Procesador streaming Python + TensorFlow
                                  |                     |
                                  |                     v
                                  |                  MinIO (S3)
                                  v
                              Cassandra
                                  |
                                  v
                               FastAPI
                                  |
                                  v
                              Power BI
```

## Servicios del docker-compose

| Servicio | Puerto | Función |
|---|---:|---|
| Kafka | 9092 | Broker para eventos IoT |
| Cassandra | 9042 | Base de datos NoSQL escalable |
| MinIO API | 9000 | Almacenamiento histórico compatible con S3 |
| MinIO Console | 9001 | Consola web de MinIO |
| FastAPI | 8000 | API REST para consulta de datos |
| Simulator | - | Generación continua de eventos IoT |
| Processor | - | Procesamiento, scoring y persistencia |

## Cómo arrancar

### 1) Requisitos

- Docker Desktop o Docker Engine + Docker Compose
- 8 GB de RAM recomendados

### 2) Levantar el entorno

```bash
docker compose up --build
```

La primera vez tardará más porque descargará imágenes y compilará dependencias de Python.

## Comprobaciones rápidas

### API

- Swagger: `http://localhost:8000/docs`
- Health: `http://localhost:8000/health`
- Estado máquinas: `http://localhost:8000/machines/status`
- Anomalías recientes: `http://localhost:8000/anomalies/recent`
- Resumen Power BI: `http://localhost:8000/powerbi/summary`
- Ficheros históricos en S3/MinIO: `http://localhost:8000/historical/files`

### MinIO

- Consola: `http://localhost:9001`
- Usuario: `minioadmin`
- Password: `minioadmin`

## Modelo de datos generado por el simulador

Cada evento IoT contiene:

```json
{
  "machine_id": "machine-01",
  "ts": "2026-04-19T12:00:00Z",
  "temperature": 72.4,
  "vibration": 1.9,
  "production_speed": 118.3,
  "energy_consumption": 44.7,
  "error_code": null
}
```

## Lógica de anomalías

El procesador usa un pequeño modelo de **autoencoder con TensorFlow** entrenado con muestras normales sintéticas. Para cada evento:

1. Lee temperatura, vibración, velocidad de producción y consumo energético.
2. Reconstruye el vector con el modelo.
3. Calcula el error cuadrático medio.
4. Si supera el umbral, marca el evento como anomalía.
5. Si existe `error_code`, fuerza anomalía de alta severidad.

## Cassandra

Se crean dos tablas:

- `machine_metrics`: histórico detallado por máquina y fecha.
- `machine_status`: último estado conocido por máquina.

## Consumo desde Power BI

Power BI no se despliega normalmente dentro de Docker. La forma recomendada es conectarlo a la API REST:

- `GET /machines/status`
- `GET /anomalies/recent`
- `GET /powerbi/summary`

Consulta la guía en `docs/powerbi.md`.

## Estructura del proyecto

```text
smartmanutech/
├── api/
├── processor/
├── simulator/
├── init/
├── minio-init/
├── docs/
├── docker-compose.yml
└── README.md
```

## Casos de uso cubiertos

- Detección proactiva de anomalías térmicas y mecánicas.
- Identificación de degradación en vibración y consumo.
- Persistencia histórica para análisis batch.
- Visualización operativa en tiempo real.
- Base técnica para mantenimiento predictivo.

## Mejoras futuras recomendadas

- Entrenamiento real con dataset histórico industrial.
- Feature store y versionado de modelos.
- Paneles Power BI con DirectQuery o refresh programado.
- Alertas por email, Teams o Telegram.
- Trazabilidad completa con schema registry.
- Airflow para orquestación de jobs batch.
- Seguridad con OAuth2, TLS y gestión de secretos.

