import base64
import json
import os
import sys
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from sqlalchemy.engine import make_url

load_dotenv()

def _get_database_url():
    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        secrets_file = Path("/workspaces/.codespaces/shared/.env-secrets")
        if secrets_file.exists():
            for line in secrets_file.read_text().splitlines():
                if line.startswith("DATABASE_URL="):
                    database_url = line.split("=", 1)[1].strip().strip("\"'")
                    break

    if not database_url:
        raise ValueError(
            "DATABASE_URL não configurada. "
            "Defina a variável no arquivo .env ou no ambiente."
        )

    database_url = database_url.strip()

    if database_url.startswith(("'", '"', "{")):
        try:
            parsed_value = json.loads(database_url)
            if isinstance(parsed_value, str):
                database_url = parsed_value
            elif isinstance(parsed_value, dict):
                database_url = (
                    parsed_value.get("url")
                    or parsed_value.get("DATABASE_URL")
                    or parsed_value.get("connectionString")
                )
        except json.JSONDecodeError:
            database_url = database_url.strip("'\"")

    if not isinstance(database_url, str):
        raise ValueError("DATABASE_URL contém um formato JSON inválido.")

    try:
        decoded_url = base64.b64decode(database_url, validate=True).decode("utf-8")
        try:
            decoded_url = json.loads(decoded_url)
        except json.JSONDecodeError:
            pass
        if isinstance(decoded_url, str):
            database_url = decoded_url
        elif isinstance(decoded_url, dict):
            database_url = (
                decoded_url.get("url")
                or decoded_url.get("DATABASE_URL")
                or decoded_url.get("connectionString")
            )
    except (base64.binascii.Error, UnicodeDecodeError):
        pass

    if not isinstance(database_url, str):
        raise ValueError("DATABASE_URL contém um formato JSON inválido.")

    if database_url.startswith("postgres://"):
        database_url = database_url.replace("postgres://", "postgresql://", 1)

    if database_url.startswith("postgresql+psycopg://"):
        database_url = database_url.replace(
            "postgresql+psycopg://",
            "postgresql://",
            1,
        )

    return database_url

def create_spark_session():
    python_executable = sys.executable
    os.environ["PYSPARK_PYTHON"] = python_executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_executable

    spark = (
        SparkSession.builder
        .appName("Olist-Data-Pipeline")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.postgresql:postgresql:42.7.5"
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def get_jdbc_properties():
    database_url = _get_database_url()
    db_url = make_url(database_url)
    jdbc_url = (
        f"jdbc:postgresql://{db_url.host}:"
        f"{db_url.port or 5432}/"
        f"{db_url.database}?sslmode=require"
    )

    return {
        "url": jdbc_url,
        "user": db_url.username,
        "password": db_url.password,
        "driver": "org.postgresql.Driver",
        "fetchsize": "5000",
        "batchsize": "5000"
    }