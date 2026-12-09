FROM python:3.12-slim

RUN pip install --no-cache-dir \
    crewai==1.15.50 \
    confluent-kafka==2.16.2 \
    "psycopg[binary]==3.3.9"

WORKDIR /app
