FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN pip install --no-cache-dir amqtt==0.12.1 paho-mqtt==2.2.0 \
    && useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin relay

COPY zendure_mqtt_relay.py run.py ./

# Starts as root only so run.py can read /data/options.json and call the
# Supervisor API; run.py drops to uid 10001 before it execs the relay.
EXPOSE 18830/tcp

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["python", "-c", "import socket; socket.create_connection(('127.0.0.1', 18830), 3).close()"]

CMD ["python", "/app/run.py"]
