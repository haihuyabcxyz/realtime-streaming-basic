import json
import time
from pathlib import Path
from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "raw_products"
DATA_FILE = Path("data/sample_products.json")


def load_products():
    with open(DATA_FILE, "r", encoding="utf-8") as f:
        return json.load(f)


def build_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda v: str(v).encode("utf-8"),
    )


def main():
    products = load_products()
    producer = build_producer()

    print("Starting producer...")

    while True:
        for product in products:
            producer.send(
                KAFKA_TOPIC,
                key=product["product_id"],
                value=product
            )
            print(f"Sent: {product['product_id']} - {product['name']}")
            time.sleep(2)

        producer.flush()
        print("Finished one round. Restarting...\n")
        time.sleep(3)


if __name__ == "__main__":
    main()