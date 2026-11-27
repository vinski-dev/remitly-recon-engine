import os
from pathlib import Path
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

host = os.getenv("POSTGRES_HOST", "localhost")
port = os.getenv("POSTGRES_PORT", "5432")
user = os.getenv("POSTGRES_USER", "postgres")
pwd = os.getenv("POSTGRES_PASSWORD", "change_me_local_dev")

# 1. Connect to default 'postgres' DB to create 'remitly_recon' (requires AUTOCOMMIT)
admin_engine = create_engine(
    f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/postgres",
    isolation_level="AUTOCOMMIT",
)

with admin_engine.connect() as conn:
    exists = conn.execute(text("SELECT 1 FROM pg_database WHERE datname = 'remitly_recon'")).first()
    if not exists:
        conn.execute(text("CREATE DATABASE remitly_recon;"))
        print("Created database: remitly_recon")
    else:
        print("Database remitly_recon already exists.")

# 2. Execute DDL scripts against 'remitly_recon'
recon_engine = create_engine(f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/remitly_recon")

for ddl_file in ["sql/ddl/01_init_schemas_and_roles.sql", "sql/ddl/02_raw_tables.sql"]:
    sql_script = Path(ddl_file).read_text(encoding="utf-8")
    with recon_engine.begin() as conn:
        conn.execute(text(sql_script))
    print(f"Executed: {ddl_file}")
