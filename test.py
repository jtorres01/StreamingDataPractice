import snowflake.connector
import os
from dotenv import load_dotenv


load_dotenv()

SF_USER = os.getenv("SNOWFLAKE_USER")
SF_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")   
SF_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")

print(SF_USER)
print(SF_PASSWORD)
print(SF_ACCOUNT)