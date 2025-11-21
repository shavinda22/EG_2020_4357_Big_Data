from kafka import KafkaConsumer
import json
import io
import avro.schema
from avro.io import DatumReader, BinaryDecoder


try:
    schema = avro.schema.parse(open("order.avsc", "r").read())
    print(" Schema loaded for DLQ inspection")
except:
    schema = None
    print(" Could not load schema, showing raw data only")

consumer = KafkaConsumer(
    "orders.dlq",
    bootstrap_servers=["localhost:29092"],
    auto_offset_reset="earliest",
    consumer_timeout_ms=5000,
    group_id="dlq-inspector"
)

def try_deserialize_avro(raw_bytes):
    """Try to deserialize Avro data, return original if fails"""
    if not schema:
        return "No schema available for deserialization"
    
    try:
        bytes_reader = io.BytesIO(raw_bytes)
        decoder = BinaryDecoder(bytes_reader)
        reader = DatumReader(schema)
        return reader.read(decoder)
    except Exception as e:
        return f"Deserialization failed: {e}"

print(" DLQ Consumer started (listening for 5 seconds)...")
print("=" * 60)

message_count = 0
for msg in consumer:
    message_count += 1
    
   
    headers = {}
    if msg.headers:
        for key, value in msg.headers:
            try:
                headers[key] = value.decode('utf-8') if value else None
            except:
                headers[key] = str(value)
    
 
    deserialized_data = try_deserialize_avro(msg.value)
    
    print(f"\n DLQ Message #{message_count}")
    print(f"   Offset: {msg.offset}")
    print(f"   Partition: {msg.partition}")
    print(f"   Headers: {headers}")
    print(f"   Reason: {headers.get('reason', 'unknown')}")
    print(f"   Deserialized data: {deserialized_data}")
    print("-" * 40)

consumer.close()

if message_count == 0:
    print(" No messages found in DLQ!")
else:
    print(f"\n Total DLQ messages: {message_count}")