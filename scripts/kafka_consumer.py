from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Listening for transactions...")

for message in consumer:
    transaction = message.value
    print(f"Received: ID={transaction['transaction_id']} | User={transaction['user_id']} | Amount={transaction['amount']} | Time={transaction['transaction_time']}")