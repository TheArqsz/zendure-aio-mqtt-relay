# Build from the repository root: docker build -f standalone/Dockerfile .
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY standalone/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY zendure_relay/zendure_mqtt_relay.py .

USER 10001:10001

EXPOSE 18830/tcp

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["python", "-c", "import os,socket; socket.create_connection(('127.0.0.1', int(os.getenv('INGRESS_PORT', '1883'))), 3).close()"]

CMD ["python", "zendure_mqtt_relay.py"]
