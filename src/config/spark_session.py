from dotenv import load_dotenv
from sqlalchemy.engine import make_url

from pyspark.sql import SparkSession

import os

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")

if not DATABASE_URL:
    raise ValueError("DATABASE_URL não configurado.")

db_url = make_url(DATABASE_URL)

JDBC_URL = (
    f"jdbc: postgresql://{db_url.host}:"
    f"{db_url.port or 5432}/"
    f"{db_url.database}?sslmode=require"
)

def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("Olist-Bronze-to-Silver")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.postgresql:postgresql:42.7.5"
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.drive.memory", "2g")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark

def get_jdbc_properties():
    
    return{
        "url": JDBC_URL,
        "user": db_url.user_name,
        "password": db_url.password,
        "drive": "org.postegresql.Driver",
        "fetchsize": "5000",
        "batchsize": "5000"
    }