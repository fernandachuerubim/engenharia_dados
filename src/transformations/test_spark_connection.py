import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

PROJECT_PYTHON = PROJECT_ROOT / ".venv" / "bin" / "python"
if PROJECT_PYTHON.exists() and Path(sys.executable).resolve() != PROJECT_PYTHON.resolve():
    os.execv(str(PROJECT_PYTHON), [str(PROJECT_PYTHON), *sys.argv])

from src.config.spark_session import (
    create_spark_session,
    get_jdbc_properties
)

def main():
    spark = None

    try:
        properties = get_jdbc_properties()
        spark = create_spark_session()

        df = (
            spark.read
            .format("jdbc")
            .option("url", properties["url"])
            .option("dbtable", "bronze.orders")
            .option("user", properties["user"])
            .option("password", properties["password"])
            .option("driver", properties["driver"])
            .option("fetchsize", properties["fetchsize"])
            .option("prepareThreshold", "0")
            .load()
        )

        print("Schema da tabela orders:")
        df.printSchema()

        print("Primeiros registros:")
        df.show(5, truncate=False)
        print("Quantidade de registros:", df.count())

    except Exception as error:
        print(f"Erro na conexão Spark: {error}")
        raise
    finally:
        if spark is not None:
            spark.stop()

if __name__ == "__main__":
    main()

