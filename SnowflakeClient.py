# snowflake_client.py
import snowflake.connector
import os
from dotenv import load_dotenv
import json

class SnowflakeClient:
    
    def __init__(self):
        load_dotenv()

        # Initialize connection 
        self.connection = snowflake.connector.connect(
            user=os.getenv("SNOWFLAKE_USER"),
            password=os.getenv("SNOWFLAKE_PASSWORD"),
            account=os.getenv("SNOWFLAKE_ACCOUNT"),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
            database=os.getenv("SNOWFLAKE_DATABASE"),
            schema=os.getenv("SNOWFLAKE_SCHEMA"),
            role=os.getenv("SNOWFLAKE_ROLE")
        )

    def insert_row(self, query, params):
        """Insert a single row into Snowflake"""
        with self.connection.cursor() as cursor:
            print(type(params))
            print(params.keys())
            cursor.execute(query, params)
            self.connection.commit()

    def close(self):
        """Close the Snowflake connection"""
        if self.connection:
            self.connection.close()
            self.connection = None
