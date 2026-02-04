import json
from kafka import KafkaConsumer as KafkaClient
from SnowflakeClient import SnowflakeClient
from kafka.errors import KafkaError

insert_sql = """
INSERT INTO test_table (
    OrderID, OrderDate, UnitCost, Price, OrderQty,
    CostOfSales, Sales, Profit, Channel, PromotionName,
    ProductName, Manufacturer, ProductSubCategory,
    ProductCategory, Region, City, Country
)
VALUES (
    %(OrderID)s, %(OrderDate)s, %(UnitCost)s, %(Price)s, %(OrderQty)s,
    %(CostOfSales)s, %(Sales)s, %(Profit)s, %(Channel)s, %(PromotionName)s,
    %(ProductName)s, %(Manufacturer)s, %(ProductSubCategory)s,
    %(ProductCategory)s, %(Region)s, %(City)s, %(Country)s
)
"""


class CSVKafkaConsumer:
    def __init__(self, topic, bootstrap_servers="b-1.democluster1.h4bca0.c3.kafka.us-east-1.amazonaws.com:9098"):
        self.consumer = KafkaClient(
            topic,
            bootstrap_servers=bootstrap_servers,
            auto_offset_reset="latest",
            enable_auto_commit=True,
            value_deserializer=lambda v: json.loads(v.decode("utf-8"))
        )

        self.snowflake = SnowflakeClient()

    def consume(self):
        """Generator that yields messages from Kafka"""
        print("Starting Kafka consumer...")

        query = insert_sql
        try:
            for message in self.consumer:
                row_dict = message.value

                # print(type(row_dict))
                # print(list(row_dict.keys()))
                self.snowflake.insert_row(query, row_dict)
        
        except KafkaError as e:
            print(f"Kafka error: {e}")
            raise
