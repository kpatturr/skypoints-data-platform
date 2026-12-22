from src.utils.spark_session import (
    PROJECT_ROOT,
    get_lake_root
)


DDL_ROOT = PROJECT_ROOT / "sql/ddl"


MEMBER_TABLES = [
    "silver.members_staging",
    "silver.members_current",
    "gold.members_india",
    "gold.members_usa",
    "gold.members_australia",
    "gold.members_canada",
    "gold.members_philippines"
]


def execute_sql(spark, sql_text):

    statements = sql_text.split(";")

    for statement in statements:

        statement = statement.strip()

        if statement:
            spark.sql(statement)


def create_tables(spark):

    lake_root = get_lake_root().as_uri()

    schema_sql = (
        DDL_ROOT / "00_schemas.sql"
    ).read_text(encoding="utf-8")

    execute_sql(
        spark,
        schema_sql
    )

    bronze_sql = (
        DDL_ROOT / "01_bronze.sql"
    ).read_text(encoding="utf-8")

    execute_sql(
        spark,
        bronze_sql.format(
            lake_root=lake_root
        )
    )

    member_template = (
        DDL_ROOT / "02_member_tables.sql"
    ).read_text(encoding="utf-8")

    for table_name in MEMBER_TABLES:

        table_path = table_name.replace(
            ".", "/"
        )

        statement = member_template.format(
            table_name=table_name,
            table_path=table_path,
            lake_root=lake_root
        )

        execute_sql(
            spark,
            statement
        )

    supporting_sql = (
        DDL_ROOT
        / "03_supporting_tables.sql"
    ).read_text(encoding="utf-8")

    execute_sql(
        spark,
        supporting_sql.format(
            lake_root=lake_root
        )
    )

    print("All Delta tables initialized.")