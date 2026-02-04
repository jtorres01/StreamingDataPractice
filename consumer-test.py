from kafka import KafkaConsumer
import json


def kafka_consumer_stream():

    consumer = KafkaConsumer(
        "csv-stream",
        bootstrap_servers="localhost:9092",
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8"))
    )

    for msg in consumer:
        print("Consumed:", msg.value)
