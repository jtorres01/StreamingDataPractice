import boto3
import os
from dotenv import load_dotenv


load_dotenv()


AWS_KEY = os.getenv("AWS_KEY")
AWS_SECRET_KEY = os.getenv("AWS_SECRET_KEY")
print(AWS_KEY)
print(AWS_SECRET_KEY)

s3 = boto3.client(
    's3',
    aws_access_key_id= AWS_KEY,
    aws_secret_access_key= AWS_SECRET_KEY,
    region_name= "us-east-1"
    )

s3.upload_file("Dataset.csv", "demo-bucket-solo", "Dataset.csv")