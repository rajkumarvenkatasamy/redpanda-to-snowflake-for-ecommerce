from datetime import datetime, timedelta
import json
import random
import time
import uuid

from kafka import KafkaProducer


def generate_random_ecommerce_order():
    """
    Generates random e-commerce order data based on the specified schema.
    """
    order_id = f"ORD{uuid.uuid4().hex[:10].upper()}"  # Unique order ID
    user_id = (
        f"USR{random.randint(1, 100):03d}"  # Random user ID (e.g., USR001 to USR100)
    )

    # Sample products and their base prices
    products = {
        "PRD001": {"name": "Laptop", "price": 1200.00},
        "PRD002": {"name": "Mouse", "price": 25.00},
        "PRD003": {"name": "Keyboard", "price": 75.00},
        "PRD004": {"name": "Monitor", "price": 300.00},
        "PRD005": {"name": "Webcam", "price": 50.00},
        "PRD006": {"name": "Headphones", "price": 100.00},
        "PRD007": {"name": "USB Drive", "price": 15.00},
        "PRD008": {"name": "External HDD", "price": 80.00},
        "PRD009": {"name": "Printer", "price": 200.00},
        "PRD010": {"name": "Router", "price": 90.00},
    }

    product_id = random.choice(list(products.keys()))
    quantity = random.randint(1, 5)  # Random quantity between 1 and 5

    base_price = products[product_id]["price"]
    # Introduce some price variation (e.g., +/- 5% of the base price)
    order_total = round(base_price * quantity * (1 + random.uniform(-0.05, 0.05)), 2)

    # Generate a recent order time
    now = datetime.now()
    # Orders can be from the last 7 days up to the current moment
    order_time = now - timedelta(
        days=random.randint(0, 7),
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59),
        seconds=random.randint(0, 59),
    )

    return {
        "order_id": order_id,
        "user_id": user_id,
        "product_id": product_id,
        "quantity": quantity,
        "order_total": order_total,
        "order_time": order_time.isoformat(timespec="seconds")
        + "Z",  # ISO 8601 with 'Z' for UTC
    }


def send_ecommerce_data():
    """
    Sends e-commerce order data to a Redpanda topic using a Kafka producer.
    """
    topic = "orders"
    producer = KafkaProducer(
        bootstrap_servers="<Your Redpanda Serverless broker hostname:port>",
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-256",
        sasl_plain_username="<Your Redpanda user>",
        sasl_plain_password="<Your Redpanda user password>",
        key_serializer=str.encode,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print("Starting to send e-commerce order data...")
    while True:
        order_data = generate_random_ecommerce_order()
        message_key = order_data[
            "order_id"
        ]

        future = producer.send(topic, key=message_key, value=order_data)
        try:
            result = future.get(timeout=15)
            print(
                f"Message sent | Order ID: {order_data['order_id']} | User ID: {order_data['user_id']} | Product: {order_data['product_id']} | Total: {order_data['order_total']} | Time: {order_data['order_time']} | Partition: {result.partition}, Offset: {result.offset}"
            )
        except Exception as e:
            print(f"Failed to send message: {e}")

        time.sleep(
            random.uniform(0.5, 2.0)
        )  # Vary the sleep time to simulate irregular order flow


# Call the function to send the e-commerce order data
send_ecommerce_data()
