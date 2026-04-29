#!/bin/sh
set -e
mc alias set local http://minio:9000 minioadmin minioadmin
mc mb -p local/iot-historical || true
mc anonymous set download local/iot-historical || true
echo "Bucket iot-historical listo"
