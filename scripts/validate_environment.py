import os
import psycopg2

from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()

print("\n===== FINCORE 360 ENVIRONMENT VALIDATION =====")

# 1. PostgreSQL connection
try:
    conn = psycopg2.connect(
        host="localhost",
        port=5432,
        database=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD")
    )

    cursor = conn.cursor()
    cursor.execute("SELECT version();")

    print("\nPOSTGRESQL: SUCCESS")
    print(cursor.fetchone()[0])

    cursor.close()
    conn.close()

except Exception as error:
    print("\nPOSTGRESQL: FAILED")
    print(error)


# 2. MongoDB connection
try:
    client = MongoClient(
        "mongodb://"
        + os.getenv("MONGO_INITDB_ROOT_USERNAME")
        + ":"
        + os.getenv("MONGO_INITDB_ROOT_PASSWORD")
        + "@localhost:27017/?authSource=admin"
    )

    client.admin.command("ping")

    print("\nMONGODB: SUCCESS")

except Exception as error:
    print("\nMONGODB: FAILED")
    print(error)


print("\n===== VALIDATION COMPLETED =====")