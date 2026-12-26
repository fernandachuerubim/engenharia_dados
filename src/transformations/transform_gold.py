from pyspark.sql import functions as F

from src.config.spark_session import (
    create_spark_session,
    get_jdbc_properties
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
        .load()
    )

def create_surrogate_key(df, source_column, key_column):
    return df.withColumn(
        key_column,
        F.sha2(F.col(source_column).cast("string"), 256)
    )

def write_gold(df, table_name, properties):
    (
        df.coaleste(2)
        .write.format("jdbc")
        .option("url", properties["url"])
        .option("dbtable", f"gold.{table_name}")
        .option("user", properties["user"])
        .option("password", properties["password"])
        .option("driver", properties["driver"])
        .option("batchsize", properties["batchsize"])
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
def build_dim_date(orders):
    dates = (
        orders
        .select(
            F.to_date("order_purchase_timestamp").alias("date")
        )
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
        .withcolumn("month_name", F.date_format("date", "MMMM"))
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

        print("Construindo dimensões...")

        dim_customer = build_dim_customer(customer)
        dim_product = build_dim_product(products)
        dim_seller = build_dim_seller(sellers)
        dim_date = build_dim_date(orders)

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

        tables = {
            "dim_customer": dim_customer,
            "dim_product": dim_product,
            "dim_seller": dim_seller,
            "dim_date": dim_date,
            "fact_orders": fact_orders,
            "fact_order_items": fact_order_items,
        }

        for table_name, df in tables.items():
            print(f"\nValidando {table_name}...")
            print(f"Registros: {df.count():,}")

            write_gold(df, table_name, properties)

        print("\nPipeline Gold finalizado!")

    finally:
        spark.stop()


if __name__ == "__main__":
    run_gold_pipeline()