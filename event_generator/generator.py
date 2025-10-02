import json
import time
import uuid
import random
from datetime import datetime
from faker import Faker
from confluent_kafka import Producer

fake = Faker()

KAFKA_BROKER = "localhost:29092"  
TOPIC = "ecommerce_events"

# Configure Kafka Producer
producer_conf = {"bootstrap.servers": KAFKA_BROKER}
producer = Producer(producer_conf)

EVENT_TYPES = ["page_view", "add_to_cart", "purchase"]
CATEGORIES = ["electronics", "fashion", "books", "home", "sports"]

def generate_event():
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": fake.uuid4(),
        "session_id": str(uuid.uuid4()),
        "event_type": random.choice(EVENT_TYPES),
        "product_id": str(uuid.uuid4()),
        "category": random.choice(CATEGORIES),
        "price": round(random.uniform(5.0, 500.0), 2),
        "quantity": random.randint(1, 5),
        "currency": random.choice(["USD", "EUR", "INR"]),
        "country": fake.country_code(),
        "user_agent": fake.user_agent(),
        "timestamp": datetime.utcnow().isoformat()
    }

def delivery_report(err, msg):
    """Called once for each message to indicate delivery result."""
    if err is not None:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✅ Delivered event to {msg.topic()} [{msg.partition()}]")

if __name__ == "__main__":
    print("🚀 Starting Event Generator...")
    while True:
        event = generate_event()
        producer.produce(TOPIC, json.dumps(event).encode("utf-8"), callback=delivery_report)
        producer.poll(0) 
        time.sleep(1)