import os

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")

if not DATABASE_URL:
    raise ValueError("DATABASE_URL não configurada.")

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    connect_args={"sslmode": "require"}
)


def test_connection():

    with engine.connect() as connection:

        result = connection.execute(
            text("""
                SELECT
                    current_database(),
                    current_user,
                    version()
            """)
        )

        return result.fetchone()


if __name__ == "__main__":

    try:
        result = test_connection()

        print("Conexão realizada com sucesso!")
        print(f"Database: {result[0]}")
        print(f"Usuário: {result[1]}")

    except Exception as error:

        print(f"Erro na conexão: {error}")