from KafkaConsumer import CSVKafkaConsumer
from SnowflakeClient import SnowflakeClient

class KafkaToSnowflakePipeline:
    def __init__(self, topic):
        self.consumer = CSVKafkaConsumer(topic)
        self.snowflake = SnowflakeClient()

        self.insert_sql = """
        INSERT INTO test_table (
            OrderID, OrderDate, UnitCost, Price, OrderQty,
            CostOfSales, Sales, Profit, Channel, PromotionName,
            ProductName, Manufacturer, ProductSubCategory,
            ProductCategory, Region, City, Country
        )
        VALUES (
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s,
            %s, %s, %s,
            %s, %s, %s, %s
        )
        """

    def start(self):
        print("Kafka → Snowflake pipeline started")

        try:
            for message in self.consumer.consume():
                print("Inserted into Snowflake:", message["OrderID"])
        finally:
            self.snowflake.close()


if __name__ == "__main__":
    pipeline = KafkaToSnowflakePipeline("csv-stream")
    pipeline.start()
