import logging
from pathlib import Path
from typing import Sequence

from sqlalchemy import text

from ingestion.load_raw_batches import get_db_engine

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)

DDL_FILES: Sequence[str] = (
    "sql/ddl/01_init_schemas_and_roles.sql",
    "sql/ddl/02_raw_tables.sql",
)


def bootstrap_warehouse_schemas(ddl_paths: Sequence[str] = DDL_FILES) -> None:
    """Idempotently execute warehouse schema & raw table DDL scripts."""
    engine = get_db_engine()
    for ddl_file in ddl_paths:
        sql_script = Path(ddl_file).read_text(encoding="utf-8")
        with engine.begin() as conn:
            conn.execute(text(sql_script))
        logger.info("Executed idempotent DDL: %s", ddl_file)


if __name__ == "__main__":
    bootstrap_warehouse_schemas()
