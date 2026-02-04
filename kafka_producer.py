import csv
import json
import time
import sys
from kafka import KafkaProducer


class CSVKafkaProducer:
    def __init__(self, topic, bootstrap_servers="b-1.democluster1.h4bca0.c3.kafka.us-east-1.amazonaws.com:9098"):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )

    def stream_csv(self, csv_path, delay=1):

        print("Starting Producer...")
        with open(csv_path, newline="", encoding="utf-8") as csvfile:
            reader = csv.DictReader(csvfile)

            for row in reader:
                self.producer.send(self.topic, value=row)
                print(f"Produced: {row}")
                time.sleep(delay)

        self.producer.flush()
        self.producer.close()

if __name__ == "__main__":
    # Check if CSV file path is provided
    if len(sys.argv) < 2:
        print("Usage: python kafka_producer.py <csv_file_path> [delay_seconds]")
        print("Example: python kafka_producer.py sales_data.csv 0.1")
        sys.exit(1)
    
    csv_file = sys.argv[1]
    delay = float(sys.argv[2]) if len(sys.argv) > 2 else 0.5
    
    print(f"Starting Kafka producer...")
    print(f"  Topic: csv-stream")
    print(f"  CSV file: {csv_file}")
    print(f"  Delay: {delay}s between messages\n")
    
    producer = CSVKafkaProducer("csv-stream")
    producer.stream_csv(csv_file, delay=delay)
