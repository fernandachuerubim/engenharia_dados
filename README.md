# Pipeline de Engenharia de Dados - Olist

Projeto de engenharia de dados que implementa um pipeline medallion com dados do
[Olist Brazilian E-Commerce Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

Os dados são extraídos de um banco SQLite, carregados em PostgreSQL na camada
Bronze, transformados com PySpark na camada Silver e consolidados no modelo
analítico da camada Gold.

## Arquitetura

```text
SQLite (Olist)
    |
    | Ingestão por lotes
    v
PostgreSQL - Bronze
    |
    | Limpeza, padronização e tipagem com PySpark
    v
PostgreSQL - Silver
    |
    | Dimensões e fatos com PySpark
    v
PostgreSQL - Gold
```

| Camada | Responsabilidade |
|---|---|
| Bronze | Dados extraídos do SQLite com os tipos convertidos para PostgreSQL |
| Silver | Dados tratados, deduplicados, tipados e validados |
| Gold | Modelo dimensional com tabelas de dimensão e fato |
| Metadata | Registro das execuções de ingestão e de seus resultados |

## Tecnologias

- Python 3.14+
- PySpark
- PostgreSQL
- SQLAlchemy
- psycopg
- python-dotenv
- SQLite
- `uv` para gerenciamento de ambiente e dependências

## Estrutura do projeto

```text
engenharia_dados/
├── data/
│   └── raw/
│       └── db_olist.sqlite
├── sql/
│   ├── 01_create_schemas.sql
│   ├── 02_create_metadata.sql
│   └── 03_validation.sql
├── src/
│   ├── config/
│   │   ├── settings.py
│   │   └── spark_session.py
│   ├── database/
│   │   └── connection.py
│   ├── ingestion/
│   │   ├── extract_sqlite.py
│   │   └── load_bronze.py
│   └── transformations/
│       ├── test_spark_connection.py
│       ├── transform_silver.py
│       └── transform_gold.py
├── pyproject.toml
└── uv.lock
```

## Pré-requisitos

- Python 3.14 ou superior
- Java configurada no ambiente, necessária para executar o PySpark
- PostgreSQL acessível por conexão JDBC
- Banco SQLite do dataset Olist
- `uv` instalado

## Configuração

Configure as variáveis no ambiente ou crie um arquivo `.env` na raiz do projeto:

```dotenv
DATABASE_URL=postgresql+psycopg://usuario:senha@host:5432/banco
SQLITE_PATH=data/raw/db_olist.sqlite
```

Exemplo para exportar as variáveis em um terminal Linux/macOS:

```bash
export DATABASE_URL='postgresql+psycopg://usuario:senha@host:5432/banco'
export SQLITE_PATH='data/raw/db_olist.sqlite'
```

Instale o projeto e suas dependências:

```bash
uv sync
```

Prepare os schemas e a tabela de metadados no PostgreSQL:

```bash
psql "$DATABASE_URL" -f sql/01_create_schemas.sql
psql "$DATABASE_URL" -f sql/02_create_metadata.sql
```

O comando `psql` pode exigir que a URL seja convertida para o formato aceito pelo
cliente. Alternativamente, execute os scripts na ferramenta de administração do
PostgreSQL.

## Execução

Execute cada etapa na ordem abaixo.

### 1. Verificar a conexão com PostgreSQL

```bash
uv run python src/database/connection.py
```

### 2. Extrair as tabelas disponíveis no SQLite

```bash
uv run python src/ingestion/extract_sqlite.py
```

### 3. Carregar dados na camada Bronze

```bash
uv run python src/ingestion/load_bronze.py
```

O processo percorre todas as tabelas do SQLite, cria as tabelas em
`bronze.*`, insere os registros em lotes e grava o resultado da execução em
`metadata.ingestion_log`.

### 4. Testar a conexão JDBC com Spark

```bash
uv run python src/transformations/test_spark_connection.py
```

### 5. Executar a transformação Silver

```bash
uv run python src/transformations/transform_silver.py
```

### 6. Executar a construção da camada Gold

```bash
uv run python src/transformations/transform_gold.py
```

## Camada Silver

A transformação Silver aplica regras de qualidade e padronização às tabelas do
Bronze:

- remoção de duplicatas;
- limpeza e padronização de textos;
- conversão de datas e timestamps;
- conversão de números, valores monetários e categorias;
- preenchimento de prefixos de CEP com cinco dígitos;
- adição da coluna `silver_processed_at`;
- validação de colunas-chave e valores nulos;
- gravação em tabelas do schema `silver`.

Tabelas processadas:

- `customer`
- `geolocation`
- `order_items`
- `order_payments`
- `order_reviews`
- `orders`
- `product_category_name`
- `products`
- `sellers`

## Camada Gold

A camada Gold contém um modelo dimensional:

### Dimensões

- `gold.dim_customer`
- `gold.dim_product`
- `gold.dim_seller`
- `gold.dim_date`

As dimensões de cliente, produto e vendedor recebem uma chave substituta
gerada por SHA-256 a partir da chave natural correspondente.

### Fatos

- `gold.fact_orders`
- `gold.fact_order_items`
- `gold.fact_payments`
- `gold.fact_reviews`

Cada fato é associado à dimensão de data por meio de uma chave no formato
`yyyyMMdd`. O pipeline também valida:

- unicidade das chaves;
- ausência de valores nulos nas chaves técnicas de itens;
- integridade dos relacionamentos de cliente e data.

## Metadados

Cada carga da camada Bronze registra em `metadata.ingestion_log`:

- tabela processada;
- origem dos dados;
- quantidade de registros lidos e inseridos;
- status da execução;
- mensagem de erro, quando houver;
- duração da execução.

## Desenvolvimento

Para abrir uma sessão Python no ambiente do projeto:

```bash
uv run python
```

Para executar um script específico:

```bash
uv run python caminho/do/script.py
```

## Observações

- O projeto assume uma conexão PostgreSQL com SSL habilitada.
- O PySpark usa o conector PostgreSQL configurado em
  `src/config/spark_session.py`.
- As cargas Silver e Gold usam modo `overwrite`, substituindo o conteúdo das
  tabelas correspondentes.
- O arquivo `.env` e os diretórios `data/raw` e `data/processed` são ignorados
  pelo Git e não devem ser versionados.
