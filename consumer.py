
import io
import json
import time
import random
import math
import sys
import traceback

try:
    from kafka import KafkaConsumer, KafkaProducer
except ImportError as e:
    print(f" Kafka import error: {e}")
    sys.exit(1)

try:
    import avro.schema
    from avro.io import DatumReader, BinaryDecoder
except ImportError as e:
    print(f" Avro import error: {e}")
    sys.exit(1)

BOOTSTRAP = ["localhost:29092"]
CONSUME_TOPIC = "orders"
DLQ_TOPIC = "orders.dlq"


try:
    schema = avro.schema.parse(open("order.avsc", "r").read())
    print(" Schema loaded successfully")
except FileNotFoundError:
    print("Error: order.avsc file not found")
    sys.exit(1)
except Exception as e:
    print(f"Error loading schema: {e}")
    sys.exit(1)


try:
    consumer = KafkaConsumer(
        CONSUME_TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id="order-consumer-group",
        enable_auto_commit=True,  
        auto_commit_interval_ms=1000,  
        auto_offset_reset="earliest",
        consumer_timeout_ms=1000
    )
    print(" Consumer connected to Kafka (auto-commit enabled)")
except Exception as e:
    print(f" Failed to create consumer: {e}")
    sys.exit(1)

try:
    dlq_producer = KafkaProducer(bootstrap_servers=BOOTSTRAP)
    print(" DLQ producer connected to Kafka")
except Exception as e:
    print(f" Failed to create DLQ producer: {e}")
    sys.exit(1)

# Running average state
count = 0
avg_price = 0.0

# Retry parameters
MAX_RETRIES = 3
BASE_BACKOFF = 1.0  

def deserialize_avro(raw_bytes):
    """Decode Avro bytes using Python avro library."""
    try:
        bytes_reader = io.BytesIO(raw_bytes)
        decoder = BinaryDecoder(bytes_reader)
        reader = DatumReader(schema)
        return reader.read(decoder)
    except Exception as e:
        print(f" Deserialization failed: {e}")
        raise

def is_transient_failure(order):
    """Simulated random transient failures (10% chance)."""
    return random.random() < 0.10

def is_permanent_failure(order):
    """Check for invalid or corrupted data."""
    try:
        if "price" not in order:
            return True
        if not isinstance(order["price"], (int, float)):
            return True
        if math.isnan(order["price"]):
            return True
        if order["price"] < 0:
            return True
        return False
    except Exception:
        return True

def send_to_dlq(raw_bytes, reason="permanent_failure"):
    """Send message to Dead Letter Queue."""
    try:
        headers = [("reason", reason.encode('utf-8'))]
        future = dlq_producer.send(DLQ_TOPIC, raw_bytes, headers=headers)
        dlq_producer.flush()
        future.get(timeout=10)
        print(f"→ Sent to DLQ (reason={reason})")
        return True
    except Exception as e:
        print(f"Failed to send to DLQ: {e}")
        return False

def process_order(order):
    """Business logic + running average."""
    global count, avg_price

    if is_transient_failure(order):
        raise RuntimeError("Simulated transient failure")

    price = float(order["price"])
    count += 1
    avg_price = avg_price + (price - avg_price) / count

    print(
        f"Processed → ID={order['orderId']} | Price={price:.2f} | "
        f"Avg={avg_price:.2f} | Count={count}"
    )

def handle_message(msg):
    raw = msg.value

    # Deserialize
    try:
        order = deserialize_avro(raw)
        print(f" Deserialized order: {order['orderId']}")
    except Exception as e:
        print("Deserialization error →", e)
        send_to_dlq(raw, "deserialization_failure")
        return True

    # Check permanent failures
    if is_permanent_failure(order):
        print(" Bad data →", order)
        send_to_dlq(raw, "bad_data")
        return True

    
    attempt = 0
    while attempt <= MAX_RETRIES:
        try:
            process_order(order)
            return True
        except RuntimeError as e:
            attempt += 1
            if attempt > MAX_RETRIES:
                print(" Max retries exceeded →", order["orderId"])
                send_to_dlq(raw, "max_retries_exceeded")
                return True

            backoff = BASE_BACKOFF * (2 ** (attempt - 1))
            print(
                f" Transient error ({order['orderId']}) attempt "
                f"{attempt}/{MAX_RETRIES} → retrying in {backoff}s"
            )
            time.sleep(backoff)

        except Exception as e:
            print("Permanent processing error:", e)
            send_to_dlq(raw, "processing_exception")
            return True

    return False

def main_loop():
    try:
        print(" Consumer started...")
        while True:
            had_any = False

            for msg in consumer:
                had_any = True
                print(f"\n Received message at offset {msg.offset}")

                handled = handle_message(msg)

                if handled:
                    
                    print(f"✔ Message processed → {msg.offset}")

            if not had_any:
                time.sleep(1)

    except KeyboardInterrupt:
        print("\n Consumer stopped by user.")
    except Exception as e:
        print(f"\n Unexpected error in main loop: {e}")
        print("Full traceback:")
        traceback.print_exc()
    finally:
        print(" Closing connections...")
        consumer.close()
        dlq_producer.close()
        print(" Connections closed")

if __name__ == "__main__":
    print("Consumer starting…")
    main_loop()