from kafka import KafkaProducer
import json
import time
from faker import Faker
import random
from datetime import datetime

fake = Faker()

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

products = ["laptop", "phone", "shoes", "watch", "headphones"]

try:
    while True:
        order = {
            "order_id": fake.uuid4(),
            "customer_id": fake.uuid4(),
            "product_id": random.choice(products),
            "amount": round(random.uniform(100, 1000), 2), 
            "quantity": random.randint(1, 5),
            "payment_method": random.choice(["card", "upi", "netbanking", "cod"]),
            "order_status": random.choice(["created", "processing", "shipped", "delivered"]),
            "event_ts": datetime.utcnow().isoformat() + "Z",
            "ingested_at": datetime.utcnow().isoformat() + "Z"
        }

        print(f"Sending: {order}")
        producer.send("orders", order)

        time.sleep(2)

except KeyboardInterrupt:
    print("\nStopping producer...")
    producer.flush()
    producer.close()