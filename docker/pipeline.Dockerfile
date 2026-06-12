FROM python:3.12-slim

WORKDIR /app
COPY python/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY python/ .

# no default command: compose picks producer.py or consumer.py
