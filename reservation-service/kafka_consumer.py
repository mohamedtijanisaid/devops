from kafka import KafkaConsumer
import json

def start_consumer():
    consumer = KafkaConsumer(
        "user_created",
        bootstrap_servers='kafka:9092',
        group_id="reservation-group",
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )

    print("🎧 Kafka consumer actif dans reservation-service...")

    for message in consumer:
        data = message.value
        print(f"📩 Reçu dans reservation-service : {data}")
        # Tu peux ensuite déclencher une action ici
