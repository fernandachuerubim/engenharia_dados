import os
import sys
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from sqlalchemy import create_engine, text

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

PROJECT_PYTHON = PROJECT_ROOT / ".venv" / "bin" / "python"
if PROJECT_PYTHON.exists() and Path(sys.executable).resolve() != PROJECT_PYTHON.resolve():
    os.execv(str(PROJECT_PYTHON), [str(PROJECT_PYTHON), *sys.argv])

from src.config.spark_session import (
    _get_database_url,
    create_spark_session,
    get_jdbc_properties
)

# 1. Funções Auxiliares
def read_bronze(spark, table_name, properties):

    return (
        spark.read
        .format("jdbc")
        .option("url", properties["url"])
        .option("dbtable", f"bronze.{table_name}")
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


def ensure_silver_table(df, table_name):
    table = f"silver.{table_name}"
    engine = create_engine(_get_database_url())

    with engine.begin() as connection:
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
                f"CREATE TABLE {quote_identifier('silver')}."
                f"{quote_identifier(table_name)} ({columns})"
            )
        )

def write_silver(df, table_name, properties):
    ensure_silver_table(df, table_name)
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
        .option("prepareThreshold", "0")
        .mode("overwrite")
        .save()
    )

    print(f"Tabela silver.{table_name} gravada com sucesso.")

# 2. Transformação dos Clientes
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
            F.col("customer_zip_code_prefix").cast("string"),
            5,
            "0"
        ) #deixa todos os valores do mesmo tamanho
    )

    return add_processing_timestamp(df)

# 3. Transformação dos Pedidos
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

# 4. Transformação dos Produtos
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
            F.col(column).cast("double")
        )

    return add_processing_timestamp(df)

# 5. Transformação dos itens dos pedidos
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

    return add_processing_timestamp(df)

# 6. Transformação dos Pagamentos
def transform_order_payments(df: DataFrame):

    df = df.dropDuplicates([
        "order_id",
        "payment_sequential"
    ])

    df = clean_string(
        df,
        ["order_id", "payment_type"]
    )

    df = df.withColumn(
        "payment_sequential",
        F.col("payment_sequential").cast("integer")
    )

    df = df.withColumn(
        "payment_type",
        F.lower(F.col("payment_type"))
    )

    df = df.withColumn(
        "payment_installments",
        F.col("payment_installments").cast("integer")
    )

    df = df.withColumn(
        "payment_value",
        F.col("payment_value").cast("decimal(12,2)")
    )

    return add_processing_timestamp(df)

# 7. Transformação das Avaliações
def transform_order_reviwes(df: DataFrame):

    df = df.dropDuplicates([
        "review_id",
        "order_id"
    ])

    date_columns = [
        "review_creation_date",
        "review_answer_timestamp"
    ]

    for column in date_columns:
        df = df.withColumn(
            column,
            F.to_timestamp(F.col(column))
        )

    df = df.withColumn(
        "review_score",
        F.col("review_score").cast("integer")
    )

    text_columns = [
        "review_comment_title",
        "review_comment_message"
    ]

    for column in text_columns:
        df = df.withColumn(
            column,
            F.trim(F.col(column)) #limpa os espaços
        )

    return add_processing_timestamp(df)

# 8. Transformação dos Vendedores
def transform_sellers(df: DataFrame):

    df = df.dropDuplicates(["seller_id"])

    df = clean_string(
        df,
        ["seller_id", "seller_city"]
    )

    df = df.withColumn(
        "seller_state",
        F.upper(F.trim(F.col("seller_state")))
    )

    df = df.withColumn(
        "seller_city",
        F.initcap(F.col("seller_city"))
    )

    df = df.withColumn(
        "seller_zip_code_prefix",
        F.lpad(
            F.col("seller_zip_code_prefix").cast("string"),
            5,
            "0"
        )
    )

    return add_processing_timestamp(df)

# 9. Transformação do Geolocalização
def transform_geolocation(df: DataFrame):

    df = df.dropDuplicates()

    df = df.withColumn(
        "geolocation_zip_code_prefix",
        F.lpad(
            F.col("geolocation_zip_code_prefix"),
            5,
            "0"
        )
    )

    df = df.withColumn(
        "geolocation_lat",
        F.col("geolocation_lat").cast("double")
    )

    df = df.withColumn(
        "geolocation_lng",
        F.col("geolocation_lng").cast("double")
    )

    df = df.withColumn(
        "geolocation_city",
        F.initcap(F.trim(F.col("geolocation_city")))
    )

    df = df.withColumn(
        "geolocation_state",
        F.upper(F.trim(F.col("geolocation_state")))
    )

    return add_processing_timestamp(df)

# 9. Transformação das Categorias
def transform_categories(df: DataFrame):

    df = df.dropDuplicates([
        "product_category_name"
    ])

    df = clean_string(
        df,
        ["product_category_name",
         "product_category_name_english"
         ]
    )

    df = df.withColumn(
        "product_category_name_english",
        F.lower(F.col("product_category_name_english"))
    )

    return add_processing_timestamp(df)

def validate_dataframe(df, table_name, key_columns):

    print(f"\nValidação: {table_name}")

    total_records = df.count()

    print(f"Total de registros: {total_records:,}")

    for column in key_columns:
        null_count = (
            df.filter(F.col(column).isNull())
            .count()
        )

        print(
            f"{column} nulos: {null_count:,}"
        )

        if null_count > 0:
            raise ValueError(
                f"{table_name}:"
                f"{column} possui valores nulos."
            )
    print("Validação concluída!")

def run_silver_pipeline():
    spark = create_spark_session()

    properties = get_jdbc_properties()

    transformations = {
        "customer": (
            transform_customer,
            ["customer_id"]
        ),

        "geolocation": (
            transform_geolocation,
            []
        ),

        "order_items": (
            transform_order_items,
            ["order_id", "order_item_id"]
        ),

        "order_payments": (
            transform_order_payments,
            ["order_id", "payment_sequential"]
        ),

        "order_reviews": (
            transform_order_reviwes,
            ["review_id", "order_id"]
        ),

        "orders": (
            transform_orders,
            ["order_id", "customer_id"]
        ),

        "product_category_name": (
            transform_categories,
            ["product_category_name"]
        ),

        "products": (
            transform_products,
            ["product_id"]
        ),

        "sellers": (
            transform_sellers,
            ["seller_id"]
        )
    }

    try:
        for table_name, (transform, keys) in transformations.items():
            print("\n" + "=" * 50)

            print(f"Processamento: {table_name}")

            # 1. Ler Bronze
            df = read_bronze(
                spark,
                table_name,
                properties
            )

            # 2. Transformar
            df = transform(df)

            # 3. Cache para reutilizar os dados nas validações e escrita
            df = df.cache()

            # 4. Validar
            validate_dataframe(
                df,
                table_name,
                keys
            )

            # 5. Gravar Silver
            write_silver(
                df,
                table_name,
                properties
            )

            df.unpersist()

        print("\nPipeline Silver finalizado!")

    finally:
        spark.stop()

if __name__ == "__main__":
    run_silver_pipeline()