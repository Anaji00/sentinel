# shared/db/bootstrap.py

import logging
from pathlib import Path
from shared.db import get_timescale

logger = logging.getLogger("db.bootstrap")

async def bootstrap_database():
    """
    Idempotent Application-Level Schema Migration.
    Reads init.sql and executes it directly against the DB.
    """
    db = await get_timescale()
    
    # Locate the init.sql file relative to this script
    sql_path = Path(__file__).resolve().parent / "init.sql"
    
    if not sql_path.exists():
        logger.error(f"FATAL: Schema file not found at {sql_path}")
        return

    # init.sql creates a new database. On an existing one it re-ran at every start, and its DROP and CREATE of the audit ledger's
    # trigger took an exclusive lock on that table each time. Changes to a live database are migrations (shared/db/migrate.py).
    try:
        present = await db.query("SELECT to_regclass('public.events') IS NOT NULL AND to_regclass('public.audit_ledger') IS NOT NULL AS ready")
        if present and present[0]["ready"]:
            logger.info("Database schema present; first-time setup skipped.")
            return
    except Exception as e:
        logger.warning("Could not tell whether the schema exists (%s); running the first-time setup, which is safe to repeat.", e)

    logger.info("Verifying and applying database schema migrations...")
    with open(sql_path, "r", encoding="utf-8") as f:
        sql = f.read()

    try:
        # Execute the entire SQL block outside a transaction wrapper
        await db.execute_without_transaction(sql)
        logger.info("✅ Database schema successfully verified and initialized.")
    except Exception as e:
        logger.error(f"🚨 Schema initialization failed: {e}")
        logger.error("If the error mentions 'vector', comment out the vector extension in init.sql.")
        raise