import sqlite3
from pathlib import Path

DB_PATH = Path("data/raw/db_olist.sqlite")


def get_tables():
    with sqlite3.connect(DB_PATH) as conn:
        query = """
            SELECT name
            FROM sqlite_master
            WHERE type = 'table'
            ORDER BY name;
        """

        cursor = conn.execute(query)

        return [row[0] for row in cursor.fetchall()]


if __name__ == "__main__":
    tables = get_tables()

    print("Tabelas encontradas:")

    for table in tables:
        print(f"- {table}")




