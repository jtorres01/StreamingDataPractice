import boto3
import pandas as pd
import snowflake.connector
import os
from dotenv import load_dotenv
from io import StringIO

load_dotenv()

# =========================
# AWS S3 CONFIG
# =========================
S3_BUCKET = os.getenv("PROJECT_S3_BUCKET")
S3_KEY = os.getenv("PROJECT_S3_URL")

AWS_Region = os.getenv("AWS_REGION")

AWS_ACCESS_KEY = os.getenv("PROJECT_S3_ACCESS_KEY")
AWS_SECRET_KEY = os.getenv("PROJECT_S3_SECRET_KEY")

# =========================
# SNOWFLAKE CONFIG
# =========================

SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE")
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE")
SNOWFLAKE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA")
SNOWFLAKE_TABLE = os.getenv("SNOWFLAKE_TABLE")
SNOWFLAKE_ROLE = os.getenv("SNOWFLAKE_ROLE")

# =========================
# 1. READ CSV FROM S3
# =========================

# Create S3 client that connects to AWS

s3 = boto3.client("s3", 
        aws_access_key_id=AWS_ACCESS_KEY,
        aws_secret_access_key=AWS_SECRET_KEY,
        region_name=AWS_Region
        )
try:
    s3.head_object(Bucket=S3_BUCKET, Key=S3_KEY)
    print("✅ S3 key exists")
except Exception as e:
    print("❌ S3 key error:", e)

obj = s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY)

# Convert s3 object data to string
csv_data = obj["Body"].read().decode("utf-8")

#Read the CSV data into a pandas DataFrame
df = pd.read_csv(StringIO(csv_data))
  

# Optional: inspect data in terminal 
print(df.head())


# =========================
# 2. CONNECT TO SNOWFLAKE
# =========================

conn = snowflake.connector.connect(
            user= SNOWFLAKE_USER,
            password = SNOWFLAKE_PASSWORD,
            account= SNOWFLAKE_ACCOUNT,
            warehouse= SNOWFLAKE_WAREHOUSE,
            database= SNOWFLAKE_DATABASE,
            schema= SNOWFLAKE_SCHEMA,
            role= SNOWFLAKE_ROLE
        )


# =========================
# 3. INSERT DATA INTO SNOWFLAKE
# =========================
from snowflake.connector.pandas_tools import write_pandas

# Formate column names for snowflake insertion
df.columns = [c.upper() for c in df.columns]

success, nchunks, nrows, _ = write_pandas(
    conn,
    df,
    table_name = SNOWFLAKE_TABLE,
    auto_create_table=False
)

print(f"Success: {success}, Rows loaded: {nrows}")

conn.close()
