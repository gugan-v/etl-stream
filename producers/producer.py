from kafka import KafkaProducer
import json
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Enter streaming data manually")

while True:
    customer_id = int(input("customer_id: "))
    order_id = int(input("order_id: "))
    amount = int(input("amount: "))
    status = input("status: ")
    country = input("country: ")
    city = input("city: ")

    data = {
        "customer_id": customer_id,
        "order_id": order_id,
        "amount": amount,
        "order_status": status,
        "country": country,
        "city": city,
        "timestamp": str(datetime.now())
    }

    producer.send("orders_topic", value=data)
    producer.flush()

    print("✅ Sent to Kafka:", data)
