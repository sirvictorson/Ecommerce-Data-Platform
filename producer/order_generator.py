from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

users = ["U001", "U002", "U003", "U004", "U005"]

products = [
    "P101",
    "P102",
    "P103",
    "P104",
    "P105"
]

payment_methods = [
    "Credit Card",
    "Debit Card",
    "PayPal",
    "Apple Pay"
]

while True:

    order = {
        "order_id": f"ORD{random.randint(10000,99999)}",
        "user_id": random.choice(users),
        "product_id": random.choice(products),
        "quantity": random.randint(1,5),
        "payment_method": random.choice(payment_methods),
        "order_timestamp": str(datetime.now())
    }

    producer.send("orders_raw", order)

    print(order)

    time.sleep(2)