import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

PROJECT_PYTHON = PROJECT_ROOT / ".venv" / "bin" / "python"
if PROJECT_PYTHON.exists() and Path(sys.executable).resolve() != PROJECT_PYTHON.resolve():
    os.execv(str(PROJECT_PYTHON), [str(PROJECT_PYTHON), *sys.argv])

from pyspark.sql import functions as F
from sqlalchemy import create_engine, text

from src.config.spark_session import (
    _get_database_url,
    create_spark_session,
    get_jdbc_properties
)

def quote_identifier(identifier):
    return '"' + identifier.replace('"', '""') + '"'


def spark_type_to_postgres(data_type):
    type_name = data_type.typeName()

    if type_name == "boolean":
        return "boolean"
    if type_name in ("byte", "short"):
        return "smallint"
    if type_name == "integer":
        return "integer"
    if type_name == "long":
        return "bigint"
    if type_name == "float":
        return "real"
    if type_name == "double":
        return "double precision"
    if type_name == "decimal":
        return f"numeric({data_type.precision},{data_type.scale})"
    if type_name == "date":
        return "date"
    if type_name in ("timestamp", "timestamp_ntz"):
        return "timestamp"
    return "text"


def ensure_gold_table(df, table_name):
    table = f"gold.{table_name}"
    engine = create_engine(_get_database_url())

    with engine.begin() as connection:
        connection.execute(text('CREATE SCHEMA IF NOT EXISTS "gold"'))
        exists = connection.execute(
            text("SELECT to_regclass(:table_name)"),
            {"table_name": table},
        ).scalar()

        if exists:
            return

        columns = ", ".join(
            f"{quote_identifier(field.name)} {spark_type_to_postgres(field.dataType)}"
            for field in df.schema.fields
        )
        connection.execute(
            text(
                f"CREATE TABLE {quote_identifier('gold')}."
                f"{quote_identifier(table_name)} ({columns})"
            )
        )


def read_silver(spark, table_name, properties):
    return (
        spark.read.format("jdbc")
        .option("url", properties["url"])
        .option("dbtable", f"silver.{table_name}")
        .option("user", properties["user"])
        .option("password", properties["password"])
        .option("driver", properties["driver"])
        .option("fetchsize", properties["fetchsize"])
        .option("prepareThreshold", "0")
        .load()
    )

def create_surrogate_key(df, source_column, key_column):
    return df.withColumn(
        key_column,
        F.sha2(F.col(source_column).cast("string"), 256)
    )

def write_gold(df, table_name, properties):
    ensure_gold_table(df, table_name)
    (
        df.coalesce(2)
        .write.format("jdbc")
        .option("url", properties["url"])
        .option("dbtable", f"gold.{table_name}")
        .option("user", properties["user"])
        .option("password", properties["password"])
        .option("driver", properties["driver"])
        .option("batchsize", properties["batchsize"])
        .option("prepareThreshold", "0")
        .mode("overwrite")
        .save()
    )

    print(f"gold.{table_name} gravada com sucesso")

# Dimensão Cliente
def build_dim_customer(customer):
    df = customer.select(
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    )

    return create_surrogate_key(
        df,
        "customer_id",
        "customer_key"
    )

# Dimensão Produto
def build_dim_product(products):
    df = products.select(
        "product_id",
        "product_category_name",
        "product_name_length",
        "product_description_length",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    )

    return create_surrogate_key(
        df,
        "product_id",
        "product_key"
    )

# Dimensão Vendedor
def build_dim_seller(sellers):
    df = sellers.select(
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state"
    )

    return create_surrogate_key(
        df,
        "seller_id",
        "seller_key"
    )

# Dimensão Data
def build_dim_date(orders, order_reviews):
    purchase_dates = orders.select(
        F.to_date("order_purchase_timestamp").alias("date")
    )

    review_dates = order_reviews.select(
        F.to_date("review_creation_date").alias("date")
    )

    dates = (
        purchase_dates
        .unionByName(review_dates)
        .filter(F.col("date").isNotNull())
        .distinct()
    )

    return (
        dates.withColumn(
            "date_key",
            F.date_format("date", "yyyyMMdd").cast("integer"),
        )
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
        .withColumn("month_name", F.date_format("date", "MMMM"))
        .withColumn("quarter", F.quarter("date"))
        .withColumn("day", F.dayofmonth("date"))
        .withColumn("weekday", F.dayofweek("date"))
    )

# Fato Pedidos
def build_fact_orders(orders, customers):
    customer_keys = customers.select(
        "customer_id",
        "customer_key"
    )

    return (
        orders
        .join(customer_keys, on="customer_id", how="left")
        .withColumn(
            "purchase_date_key",
            F.date_format(
                F.to_date("order_purchase_timestamp"),
                "yyyyMMdd"
            ).cast("integer")
        )
        .select(
            "order_id",
            "customer_key",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        )
    )

# Fato Itens dos Pedidos
def build_fact_order_items(
        order_items,
        orders,
        customers,
        products,
        sellers
):
    
    customer_keys = customers.select(
        "customer_id",
        "customer_key"
    )

    product_keys = products.select(
        "product_id",
        "product_key"
    )

    seller_keys = sellers.select(
        "seller_id",
        "seller_key"
    )

    order_data = (
        orders
        .join(customer_keys, on="customer_id", how="left")
        .select(
            "order_id",
            "customer_key",
            "order_purchase_timestamp"
        )
        .withColumn(
            "purchase_date_key",
            F.date_format(
                F.to_date("order_purchase_timestamp"),
                "yyyyMMdd",
            ).cast("integer"),
        )
        .drop("order_purchase_timestamp")
    )

    return (
        order_items
        .join(order_data, on="order_id", how="left")
        .join(product_keys, on="product_id", how="left")
        .join(seller_keys, on="seller_id", how="left")
        .select(
            "order_id",
            "order_item_id",
            "customer_key",
            "product_key",
            "seller_key",
            "purchase_date_key",
            "price",
            "freight_value"
        )
        .withColumn("quantity", F.lit(1)) #retorna o primeiro valor da quantidade
        .withColumn(
            "total_item_value",
            F.col("price") + F.col("freight_value"),
        )
    )

def build_fact_payments(order_payments, orders):
    order_data = (
        orders
        .select(
            "order_id",
            "order_purchase_timestamp"
        )
        .withColumn(
            "purchase_date_key",
            F.date_format(
                F.to_date("order_purchase_timestamp"),
                "yyyyMMdd",
            ).cast("integer"),
        )
        .drop("order_purchase_timestamp")
    )
    return (
        order_payments
        .join(order_data, on="order_id", how="left")
        .select(
            "order_id",
            "payment_sequential",
            "purchase_date_key",
            "payment_type",
            "payment_installments",
            "payment_value"
        )
    )

def build_fact_reviews(order_reviews, orders):
    order_data = (
        orders
        .select(
            "order_id",
            "order_purchase_timestamp"
        )
        .withColumn(
            "purchase_date_key",
            F.date_format(
                F.to_date("order_purchase_timestamp"),
                "yyyyMMdd",

            ).cast("integer")
        )
        .drop("order_purchase_timestamp")
    )

    return (
        order_reviews
        .join(order_data, on="order_id", how="left")
        .withColumn(
            "review_date_key",
            F.date_format(
                F.to_date("review_creation_date"),
                "yyyyMMdd",

            ).cast("integer")
        )
        .select(
            "review_id",
            "order_id",
            "purchase_date_key",
            "review_date_key",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
        )
    )

def validate_unique_key(df, columns, table_name):
    duplicates = (
        df.groupBy(*columns)
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicates.limit(1).count() > 0:
        raise ValueError(
            f"{table_name}: existem chaves duplicadas em {columns}"
        )

def validate_not_null(df, columns, table_name):
    for column in columns:
        null_count = (
            df.filter(F.col(column).isNull()).count()
        )

        if null_count > 0:
            raise ValueError(
                f"{table_name}: {null_count} valores nulos"
            )

def validate_relationship(df, column, table_name):
    missing_count = (
        df.filter(F.col(column).isNull()).count()
    )

    if missing_count > 0:
        raise ValueError(
            f"{table_name}: {missing_count} registros"
            f"sem relacionamento na coluna {column}"
        )

def run_gold_pipeline():
    spark = create_spark_session()
    properties = get_jdbc_properties()

    try:
        print("Lendo tabelas Silver...")

        customer = read_silver(spark, "customer", properties)
        products = read_silver(spark, "products", properties)
        sellers = read_silver(spark, "sellers", properties)
        orders = read_silver(spark, "orders", properties)
        order_items = read_silver(spark, "order_items", properties)
        order_payments = read_silver(spark, "order_payments", properties)
        order_reviews = read_silver(spark, "order_reviews", properties)

        print("Construindo dimensões...")

        dim_customer = build_dim_customer(customer)
        dim_product = build_dim_product(products)
        dim_seller = build_dim_seller(sellers)
        dim_date = build_dim_date(orders, order_reviews)

        print("Construindo fatos...")

        fact_orders = build_fact_orders(
            orders, 
            dim_customer,
        )

        fact_order_items = build_fact_order_items(
            order_items,
            orders,
            dim_customer,
            dim_product,
            dim_seller,
        )

        fact_payments = build_fact_payments(
            order_payments,
            orders
        )

        fact_reviews = build_fact_reviews(
            order_reviews,
            orders
        )

        tables = {
            "dim_customer": dim_customer,
            "dim_product": dim_product,
            "dim_seller": dim_seller,
            "dim_date": dim_date,
            "fact_orders": fact_orders,
            "fact_order_items": fact_order_items,
            "fact_payments": fact_payments,
            "fact_reviews": fact_reviews
        }

        validate_unique_key(
            dim_customer,
            ["customer_id"],
            "dim_customer"
        )

        validate_unique_key(
            dim_product,
            ["product_id"],
            "dim_product"
        )

        validate_unique_key(
            dim_seller,
            ["seller_id"],
            "dim_seller"
        )

        validate_unique_key(
            fact_orders,
            ["order_id"],
            "fact_orders"
        )

        validate_unique_key(
            fact_order_items,
            ["order_id", "order_item_id"],
            "fact_order_items"
        )

        validate_unique_key(
            fact_payments,
            ["order_id", "payment_sequential"],
            "fact_payments"
        )

        validate_unique_key(
            fact_reviews,
            ["review_id", "order_id"],
            "fact_reviews"
        )

        validate_not_null(
            fact_order_items,
            ["product_key", "seller_key"],
            "fact_order_items"
        )

        validate_relationship(
            fact_orders,
            "customer_key",
            "fact_orders"
        )

        validate_relationship(
            fact_payments,
            "purchase_date_key",
            "fact_payments"
        )

        validate_relationship(
            fact_reviews,
            "review_date_key",
            "fact_reviews"
        )

        for table_name, df in tables.items():
            print(f"\nValidando {table_name}...")
            print(f"Registros: {df.count():,}")

            write_gold(df, table_name, properties)

        print("\nPipeline Gold finalizado!")

    finally:
        spark.stop()

if __name__ == "__main__":
    run_gold_pipeline()

