
import time
import uuid
import random
import io
from kafka import KafkaProducer
import avro.schema
import avro.io
import json
import argparse


with open("order.avsc", "r") as f:
    schema = avro.schema.parse(f.read())

producer = KafkaProducer(bootstrap_servers=["localhost:29092"])

PRODUCTS = ["Item1", "Item2", "Item3", "Item4", "Widget", "Gadget"]

def serialize_avro(record):
    """Return bytes of Avro serialized record."""
    writer = avro.io.DatumWriter(schema)
    bytes_writer = io.BytesIO()
    encoder = avro.io.BinaryEncoder(bytes_writer)
    writer.write(record, encoder)
    return bytes_writer.getvalue()

def produce_loop(topic="orders", interval=1.0):
    try:
        while True:
            order = {
                "orderId": str(uuid.uuid4()),
                "product": random.choice(PRODUCTS),
             
                "price": round(random.uniform(5.0, 200.0), 2)
            }
            avro_bytes = serialize_avro(order)
           
            producer.send(topic, avro_bytes)
            producer.flush()
            print(f"Produced: {order}")
            time.sleep(interval)
    except KeyboardInterrupt:
        print("Producer stopped")
    finally:
        producer.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between messages")
    args = parser.parse_args()
    produce_loop(topic=args.topic, interval=args.interval)