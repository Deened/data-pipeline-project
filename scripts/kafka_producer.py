import json
import time
import random
from kafka import KafkaProducer
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def generate_transaction():
    return {
        "transaction_id": random.randint(1000, 9999),
        "user_id": random.randint(1, 100),
        "amount": round(random.uniform(10.0, 1000.0), 2),
        "transaction_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }

print("Sending transactions to Kafka...")

for i in range(10):
    transaction = generate_transaction()
    producer.send('transactions', value=transaction)
    print(f"Sent: {transaction}")
    time.sleep(1)

producer.flush()
print("Done.")