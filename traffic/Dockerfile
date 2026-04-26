FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir kafka-python-ng

COPY producer.py .

ENV KAFKA_BOOTSTRAP_SERVERS=""
ENV TOPIC=""
ENV MESSAGE_TYPE=""
ENV RATE_HZ="1.0"

CMD ["python", "producer.py"]
