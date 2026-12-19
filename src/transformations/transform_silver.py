from pyspark.sql import functions as F
from pyspark.sql import DataFrame

from src.config.spark_session import (
    create_spark_session,
    get_jdbc_properties
)

# 1. Funções Auxiliares
def read_bronze(spark, table_name, properties):

    return (
        spark.read
        .format("jdbc")
        .option("url", properties["url"])
        .option("dbtable", f"branze.{table_name}")
        .option("user", properties["user"])
        .option("password", properties["password"])
        .option("driver", properties["driver"])
        .option("fetchsize", properties["fetchsize"])
        .load()
    )

def add_processing_timestamp(df):

    return df.withColumn(
        "silver_processed_at",
        F.current_timestamp()
    )

def clean_string(df, columns):

    for column in columns:

        df = df.withColumn(
            column,
            F.trim(F.col(column))
        )

    return df

def write_silver(df, table_name, properties):
    (
        df.coalesce(2) #quantidade de partições
        .write
        .format("jdbc")
        .option("url", properties["url"])
        .option("dbtable", f"silver.{table_name}")
        .option("user", properties["user"])
        .option("password", properties["password"])
        .option("driver", properties["driver"])
        .option("batchsize", properties["batchsize"])
        .mode("overwrite")
        .save()
    )

    print(f"Tabela silver.{table_name} gravada com sucesso.")

def transform_customer(df: DataFrame):

    df = df.dropDuplicates(["customer_id"])
    
    df = clean_string(
        df,
        ["customer_id", "customer_unique_id", "customer_city"]
    )


    df = df.withColumn(
        "customer_state",
        F.upper(F.trim(F.col("customer_state")))
    )

    df = df.withColumn(
        "customer_city",
        F.initcap(F.col("customer_city")) #pega a primeira letra de cada palavra e coloca em letra maiuscula
    )

    df = df.withColumn(
        "customer_zip_code_prefix",
        F.lpad(
            F.col("customer_zip_code_previx").cast("string"),
            5,
            "0"
        ) #deixa todos os valores do mesmo tamanho
    )

    return add_processing_timestamp(df)

def transform_orders(df: DataFrame):

    df = df.dropDuplicates(["order_id"])

    date_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    ]

    for column in date_columns:
        df = df.withColumn(
            column,
            F.to_timestamp(F.col(column))
        ) 

    df = df.withColumn(
        "order_status",
        F.lower(F.trim(F.col("order_status")))
    )

    return add_processing_timestamp(df)

def transform_products(df: DataFrame):

    df = df.dropDuplicates(["product_id"])

    df = clean_string(
        df,
        ["product_id", "product_category_name"]
    )

    df = (
        df
        .withColumnRenamed(
            "product_name_lenght",
            "product_name_length"
        )
        .withColumnRenamed(
            "product_description_lenght",
            "product_description_length"
        )
    )

    numeric_columns = [
        "product_name_length",
        "product_description_length",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    ]

    for column in numeric_columns:

        df = df.withColumn(
            column,
            F.col(column).cost("double")
        )

    return add_processing_timestamp(df)

def transform_order_items(df: DataFrame):

    df = df.dropDuplicates([
        "order_id",
        "order_item_id"
    ])

    df = clean_string(
        df,
        ["order_id", "product_id", "seller_id"]
    )

    df = df.withColumn(
        "order_item_id",
        F.col("order_item_id").cast("integer")
    )

    df = df.withColumn(
        "shipping_limit_date",
        F.to_timestamp("shipping_limit_date")
    )   

    df = df.withColumn(
        "price",
        F.col("price").cast("decimal(12,2)")
    )

    df = df.withColumn(
        "freight_value",
        F.col("freight_value").cast("decimal(12,2)")
    )

    return add_processing_timestamp