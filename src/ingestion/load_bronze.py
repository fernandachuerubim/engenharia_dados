import os
import re 
import sqlite3
import time

from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")

SQLITE_PATH = Path(
    os.getenv("SQLITE_PATH", r"data\raw\db_olist.sqlite")
)

CHUNK_SIZE = 5000

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    connect_args={"sslmode": "require"}
)

# 1. Validar identificadores SQL
def quote_identifier(identifier):
    if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", identifier): #re é de regex que ajuda a identificar padrão, e fullmatch todos os caracteres tem que participar
        raise ValueError(f"Identificador inválido: {identifier}")

    return f'"{identifier}"'

# 2. Mapear tipos SQLite para PostgreSQL
def map_sqlite_type(sqlite_type):
    data_type = sqlite_type.upper()

    if "INT" in data_type:
        return "BIGINT"

    if any(t in data_type for t in ["REAL", "FLOAT", "DOUBLE"]):
        return "DOUBLE PRECISION"

    if "BLOB" in data_type:
        return "BYTEA"

    if any(t in data_type for t in ["NUMERIC", "DECIMAL"]):
        return "NUMERIC"

    return "TEXT"

# 3. Identificar tabelas
def get_tables(sqlite_conn):

    query = """
        SELECT name
        FROM sqlite_master
        WHERE type = 'table'
        AND name NOT LIKE 'sqlite_%'
        ORDER BY name;
    """

    return [
        row[0]
        for row in sqlite_conn.execute(query).fetchall()
    ]

# 4. Identificar colunas
def get_columns(sqlite_conn, table_name):
    table = quote_identifier(table_name)

    query = f"PRAGMA table_info({table})"

    columns = sqlite_conn.execute(query).fetchall()

    return [
        {
            "name": column[1],
            "type": column[2]
        }

        for column in columns
    ] 

# 5. Criar tabela Bronze dinamicamente
def create_bronze_table(pg_conn, table_name, columns):
    table = quote_identifier(table_name)

    column_definitions = []

    for column in columns:
        name = quote_identifier(column['name'])

        data_type = map_sqlite_type(column['type'])

        column_definitions.append(
            f'{name} {data_type}'
        )

    ddl = f"""
        DROP TABLE IF EXISTS bronze.{table};

        CREATE TABLE bronze.{table}(
            {", ".join(column_definitions)}
        )
    """

    pg_conn.execute(text(ddl)) #está executando a query no postgress

# 6. Inserir os dados em lotes
def insert_batches(
        sqlite_conn, 
        pg_conn,
        table_name,
        columns
):
    table = quote_identifier(table_name)

    column_names = [
        column ['name']
        for column in columns 
    ]

    select_query = f"""
        SELECT *
        FROM {table}
    """

    cursor = sqlite_conn.execute(select_query)

    quoted_columns = ", ".join(
        quote_identifier(column)
        for column in column_names
    )

    parameters = ", ".join(
        f":{column}"
        for column in column_names
    )

    insert_query = text(
        f"""
            INSERT INTO bronze.{table}
            ({quoted_columns})
            VALUES({parameters})
        """
    )

    records_read = 0

    while True:

        batch = cursor.fetchmany(CHUNK_SIZE)

        if not batch:
            break

        records = [
            dict(zip(column_names, row))
            for row in batch 
        ]

        pg_conn.execute(
            insert_query,
            records
        )

        records_read = records_read + len(records)

        print(
            f"{table_name}: "
            f"{records_read:,} registros processados"
        )

    return records_read

# 7. Registrar execução
def log_ingestion(
        table_name,
        records_read,
        records_inserted,
        status,
        elapsed, #tempo de execução
        error_message=None
):
    query = text("""
        INSERT INTO metadata.ingestion_log(
            table_name,
            source_name,
            records_read,
            records_inserted,
            status,
            error_message,
            execution_time_seconds
        )
        VALUES(
            :table_name,
            :source_name,
            :records_read,
            :records_inserted,
            :status,
            :error_message,
            :elapsed
        )
    """)

    with engine.begin() as conn:
        conn.execute(
            query,
            {
                "table_name": table_name,
                "source_name": SQLITE_PATH.name,
                "records_read": records_read,
                "records_inserted": records_inserted,
                "status": status,
                "error_message": error_message,
                "elapsed": elapsed
            }
        )

# 8. Executar ingestão de uma tabela
def load_table(sqlite_conn, table_name):

    start_time = time.perf_counter()

    records_read = 0

    try:
        columns = get_columns(
            sqlite_conn,
            table_name
        )

        if not columns:
            raise ValueError("Tabela sem colunas")

        with engine.begin() as pg_conn:
            create_bronze_table(
                pg_conn,
                table_name,
                columns
            )

            records_read = insert_batches(
                sqlite_conn,
                pg_conn,
                table_name,
                columns
            )

            elapsed = round(
                time.perf_counter() - start_time,
                2
            )

            log_query = text(
                """
                INSERT INTO metadata.ingestion_log(
                    table_name,
                    source_name,
                    records_read,
                    records_inserted,
                    status,
                    execution_time_seconds
                )
                VALUES (
                    :table_name,
                    :source_name,
                    :records_read,
                    :records_inserted,
                    'SUCCESS',
                    :elapsed
                )
                """
            )

            pg_conn.execute(
                log_query,
                {
                    "table_name": table_name,
                    "source_name": SQLITE_PATH.name,
                    "records_read": records_read,
                    "records_inserted": records_read,
                    "elapsed": elapsed
                }
            )

            print(f"\nSUCCESS: {table_name}")

            return True

    except Exception as error:

        elapsed = round(
            time.perf_counter() - start_time,
            2
        )

        print(f"\nERROR: {table_name}: {error}")

        try:
            log_ingestion(
                table_name = table_name,
                records_read = records_read,
                records_inserted = 0,
                status = "FAILED",
                elapsed = elapsed,
                error_message = str(error)
            )

        except Exception as log_error:
            print(f"Error ao registrar log: {log_error}")

        return False

# 9. Executar todas as tabelas
def run_pipeline():
    if not SQLITE_PATH.exists():
        raise FileNotFoundError(
            f"Banco SQLite não encontrado: {SQLITE_PATH}"
        )

    print("Iniciando pipeline Bronze...")

    with sqlite3.connect(SQLITE_PATH) as sqlite_conn:
        tables = get_tables(sqlite_conn)

        print(f"Tabelas encontradas: {len(tables)}")

        results = {}

        for table in tables:
            print(f"\nProcessando tabela: {table}")

            results[table] = load_table(
                sqlite_conn,
                table
            )

    print("\n========== RESULTADO ==========")

    for table, success in results.items():
        print(
            f"{table}: "
            f"{'SUCCESS' if success else 'FAILED'}"
        )

    print("\nPipeline finalizado!")

if __name__ == '__main__':
    run_pipeline()



















