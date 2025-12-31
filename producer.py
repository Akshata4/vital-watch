import json
import random
import time

from confluent_kafka import Producer

conf = {
    "bootstrap.servers": "<your_kafka_bootstrap_servers>",
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": "<your_sasl_username>",
    "sasl.password": "<your_sasl_password>",
}

topic = "wearable.raw.http"
p = Producer(conf)

device_ids = ["p1", "p2", "p3", "p4"]

def make_event():
    return {
        "device_id": random.choice(device_ids),
        "timestamp": int(time.time() * 1000),
        "heart_rate": random.randint(50, 170)
    }

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed for record {msg.key()}: {err}")
    # else: print(f"Record produced to {msg.topic()}[{msg.partition()}] at offset {msg.offset()}")

while True:
    event = make_event()
    p.produce(
        topic,
        key=event["device_id"],
        value=json.dumps(event),
        callback=delivery_report,
    )
    p.poll(0)
    time.sleep(30)  # 2 events per second

p.flush()
