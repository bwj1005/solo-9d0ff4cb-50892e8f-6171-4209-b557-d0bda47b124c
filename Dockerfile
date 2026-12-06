FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DRAIN_DB_PATH=/data/drain.db

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY seed.py .

RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 8000

# Seed on first start (idempotent), then serve. /docs is available at
# http://localhost:8000/docs
CMD ["sh", "-c", "python seed.py && uvicorn app.main:app --host 0.0.0.0 --port 8000"]
