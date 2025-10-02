import os
import json
import time
import uuid
import threading
import logging
from datetime import datetime
from faker import Faker
from fastapi import FastAPI, Query
from pydantic import BaseModel
from confluent_kafka import Producer

# ----- Config -----
fake = Faker()
app = FastAPI()
logging.basicConfig(level=logging.INFO)

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_USER = os.environ.get("TOPIC_USER", "user_events")
TOPIC_PURCHASE = os.environ.get("TOPIC_PURCHASE", "purchase_events")

producer_conf = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "linger.ms": 50,
    "batch.num.messages": 1000,
}
producer = Producer(producer_conf)

# background producer thread
stop_event = threading.Event()
producer_thread = None
thread_lock = threading.Lock()


# ----- Event generator -----
def gen_event():
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": str(uuid.uuid4()),
        "session_id": str(uuid.uuid4()),
        "event_type": fake.random_element(elements=("view", "add_to_cart", "purchase", "checkout")),
        "product_id": str(fake.random_int(min=1000, max=9999)),
        "category": fake.random_element(elements=("books", "electronics", "clothing", "home")),
        "price": round(fake.random_number(digits=3) / 10, 2),
        "quantity": fake.random_int(min=1, max=5),
        "currency": "USD",
        "country": fake.country_code(),
        "user_agent": fake.user_agent(),
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }


def delivery_report(err, msg):
    """Delivery callback to confirm message success/failure"""
    if err is not None:
        logging.error(f"Delivery failed for record {msg.key()}: {err}")
    else:
        logging.debug(f"Record successfully produced to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")


def background_producer(rate_per_sec: int):
    logging.info("Background producer started at %d msg/sec", rate_per_sec)
    try:
        while not stop_event.is_set():
            for _ in range(rate_per_sec):
                ev = gen_event()
                topic = TOPIC_PURCHASE if ev["event_type"] == "purchase" else TOPIC_USER
                producer.produce(
                    topic,
                    key=ev["user_id"].encode("utf-8"),
                    value=json.dumps(ev).encode("utf-8"),
                    callback=delivery_report
                )
            producer.poll(0)  # trigger delivery callbacks
            time.sleep(1)
    finally:
        producer.flush()
        logging.info("Background producer stopped")


# ----- API models -----
class RateRequest(BaseModel):
    rate: int = 10


# ----- FastAPI routes -----
@app.post("/produce")
def start_produce(rate: int = Query(10, description="Messages per second")):
    global producer_thread
    with thread_lock:
        if producer_thread and producer_thread.is_alive():
            return {"status": "already_running", "rate": rate}
        stop_event.clear()
        producer_thread = threading.Thread(target=background_producer, args=(rate,), daemon=True)
        producer_thread.start()
    return {"status": "started", "rate": rate}


@app.post("/stop")
def stop_produce():
    global producer_thread
    stop_event.set()
    if producer_thread:
        producer_thread.join(timeout=5)
    producer.flush()
    return {"status": "stopped"}


@app.post("/once")
def produce_once():
    ev = gen_event()
    topic = TOPIC_PURCHASE if ev["event_type"] == "purchase" else TOPIC_USER
    producer.produce(
        topic,
        key=ev["user_id"].encode("utf-8"),
        value=json.dumps(ev).encode("utf-8"),
        callback=delivery_report
    )
    producer.flush()
    return {"status": "sent", "event": ev}


@app.get("/status")
def status():
    running = producer_thread.is_alive() if producer_thread else False
    return {"running": running}
