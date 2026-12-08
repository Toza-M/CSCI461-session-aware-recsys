# REES46 -> Kafka replayer. Run via: docker compose run --rm replayer --input /data/sample/tiny.csv
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

# confluent-kafka ships manylinux wheels with librdkafka included: no compiler needed
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY replay.py .
RUN useradd --system --uid 10001 replayer
USER replayer

# exec form: python is PID 1 and receives Ctrl+C/SIGTERM directly (replay.py handles them)
ENTRYPOINT ["python", "replay.py"]
