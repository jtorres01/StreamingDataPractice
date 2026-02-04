from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("KafkaToSpark") \
    .getOrCreate()

schema = StructType([
    StructField("OrderID", StringType()),
    StructField("OrderDate", StringType()),
    StructField("UnitCost", DoubleType()),
    StructField("Price", DoubleType()),
    StructField("OrderQty", IntegerType()),
    StructField("CostOfSales", DoubleType()),
    StructField("Sales", DoubleType()),
    StructField("Profit", DoubleType()),
    StructField("Channel", StringType()),
    StructField("PromotionName", StringType()),
    StructField("ProductName", StringType()),
    StructField("Manufacturer", StringType()),
    StructField("ProductSubCategory", StringType()),
    StructField("ProductCategory", StringType()),
    StructField("Region", StringType()),
    StructField("City", StringType()),
    StructField("Country", StringType())
])

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers",
            "b-1.democluster1.h4bca0.c3.kafka.us-east-1.amazonaws.com:9098") \
    .option("subscribe", "csv-stream") \
    .option("startingOffsets", "latest") \
    .option("kafka.security.protocol", "SASL_SSL") \
    .option("kafka.sasl.mechanism", "AWS_MSK_IAM") \
    .option("kafka.sasl.client.callback.handler.class",
            "software.amazon.msk.auth.iam.IAMClientCallbackHandler") \
    .load()

parsed_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")
