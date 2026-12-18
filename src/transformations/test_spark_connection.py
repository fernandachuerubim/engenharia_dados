from src.config.spark_session import (
    create_spark_session,
    get_jdbc_properties
)

def main():
    spark = create_spark_session()

    properties = get_jdbc_properties()

    df = (
        spark.read
        .format("jdbc")
        .option("url", properties["url"])
        
    )