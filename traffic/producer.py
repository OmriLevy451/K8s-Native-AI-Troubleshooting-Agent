import os
import time
import datetime
import json
import random
from kafka import kafkaProducer

def build_log():
    return {"level": random.choice(["INFO","WARN","ERROR"]),
            "ts": datetime.now().isoformat()}

def build_metric():
    return {"cpu": random.uniform(0, 100),
            "memory": random.uniform(0, 100)}

dispatch_table = {
    "log": build_log,
    "metric": build_metric,
}
def main():
    topic = os.environ["TOPIC"]
    rate_hz = float(os.environ.get("RATE_HZ", "1.0"))
    message_type = os.environ["MESSAGE_TYPE"]
    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    sleep_time = 1.0 / rate_hz if rate_hz > 0 else 1.0

    producer = kafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer = lambda message: json.dumps(message).encode('utf-8')
    )

    if message_type not in dispatch_table:
        raise ValueError(f"Unknown message_type: {message_type}")
    
    build_message = dispatch_table[message_type]

    print(f"Starting producer: Topic='{topic}', Role='{message_type}', Rate='{rate_hz}Hz'")
    try:
        while True:
            message = build_message()
            producer.send(topic, value=message)
            time.sleep(sleep_time)
    finally:
        producer.close()


if __name__ == "__main__":
    main()