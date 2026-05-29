import os
import logging
from contextlib import contextmanager
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker, scoped_session
from sqlalchemy.pool import QueuePool
from tenacity import retry, stop_after_attempt, wait_exponential

logger = logging.getLogger(__name__)

DB_POOL_SIZE = int(os.environ.get("US_DB_POOL_SIZE", "20"))
DB_MAX_OVERFLOW = int(os.environ.get("US_DB_MAX_OVERFLOW", "10"))
DB_POOL_TIMEOUT = int(os.environ.get("US_DB_POOL_TIMEOUT", "30"))
DB_POOL_RECYCLE = int(os.environ.get("US_DB_POOL_RECYCLE", "3600"))

_engine = None
_session_factory = None
_scoped_session = None


def get_db_url():
    db_type = os.environ.get("US_DB_TYPE", "sqlite")
    if db_type == "sqlite":
        return "sqlite:///./data/scheduler.db"
    user = os.environ.get("US_DB_USER", "scheduler")
    password = os.environ.get("US_DB_PASSWORD", "scheduler")
    host = os.environ.get("US_DB_HOST", "localhost")
    port = os.environ.get("US_DB_PORT", "5432")
    db_name = os.environ.get("US_DB_NAME", "scheduler")
    return f"postgresql://{user}:{password}@{host}:{port}/{db_name}"


def init_db():
    global _engine, _session_factory, _scoped_session

    if _engine is not None:
        return

    db_url = get_db_url()
    logger.info("Initializing database connection pool: size=%d, max_overflow=%d",
                DB_POOL_SIZE, DB_MAX_OVERFLOW)

    _engine = create_engine(
        db_url,
        poolclass=QueuePool,
        pool_size=DB_POOL_SIZE,
        max_overflow=DB_MAX_OVERFLOW,
        pool_timeout=DB_POOL_TIMEOUT,
        pool_recycle=DB_POOL_RECYCLE,
        pool_pre_ping=True,
        echo=False,
    )

    _session_factory = sessionmaker(bind=_engine)
    _scoped_session = scoped_session(_session_factory)

    _init_tables()


def _init_tables():
    with get_session() as session:
        session.execute(text("""
            CREATE TABLE IF NOT EXISTS schedules (
                id TEXT PRIMARY KEY,
                firmware_id TEXT NOT NULL,
                target_version TEXT NOT NULL,
                strategy TEXT NOT NULL DEFAULT 'rolling',
                batch_size INTEGER NOT NULL DEFAULT 10,
                status TEXT NOT NULL DEFAULT 'pending',
                scheduled_at TEXT,
                created_at TEXT NOT NULL,
                completed_at TEXT
            )
        """))
        session.execute(text("""
            CREATE TABLE IF NOT EXISTS schedule_devices (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                schedule_id TEXT NOT NULL,
                device_id TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                attempted_at TEXT,
                completed_at TEXT,
                error_message TEXT,
                retry_count INTEGER NOT NULL DEFAULT 0,
                FOREIGN KEY (schedule_id) REFERENCES schedules(id)
            )
        """))
        session.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_schedule_devices_schedule_id 
            ON schedule_devices(schedule_id)
        """))
        session.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_schedule_devices_status 
            ON schedule_devices(status)
        """))
        session.execute(text("""
            CREATE TABLE IF NOT EXISTS grayscale_rules (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                description TEXT DEFAULT '',
                firmware_id TEXT NOT NULL,
                target_version TEXT NOT NULL,
                region TEXT,
                hardware_version TEXT,
                model TEXT,
                canary_percentage REAL NOT NULL DEFAULT 10,
                failure_threshold REAL NOT NULL DEFAULT 15.0,
                check_window_seconds INTEGER NOT NULL DEFAULT 300,
                max_batches INTEGER NOT NULL DEFAULT 5,
                status TEXT NOT NULL DEFAULT 'active',
                created_at TEXT NOT NULL
            )
        """))
        session.execute(text("""
            CREATE TABLE IF NOT EXISTS canary_batches (
                id TEXT PRIMARY KEY,
                rule_id TEXT NOT NULL,
                batch_index INTEGER NOT NULL DEFAULT 0,
                total_count INTEGER NOT NULL DEFAULT 0,
                succeeded_count INTEGER NOT NULL DEFAULT 0,
                failed_count INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'pending',
                failure_threshold REAL NOT NULL DEFAULT 15.0,
                check_window_seconds INTEGER NOT NULL DEFAULT 300,
                created_at TEXT NOT NULL,
                evaluated_at TEXT,
                FOREIGN KEY (rule_id) REFERENCES grayscale_rules(id)
            )
        """))
        session.execute(text("""
            CREATE TABLE IF NOT EXISTS canary_batch_devices (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_id TEXT NOT NULL,
                device_id TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                completed_at TEXT,
                FOREIGN KEY (batch_id) REFERENCES canary_batches(id)
            )
        """))
        session.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_canary_batches_rule_id 
            ON canary_batches(rule_id)
        """))
        session.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_canary_batches_status 
            ON canary_batches(status)
        """))
        session.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_canary_batch_devices_batch_id 
            ON canary_batch_devices(batch_id)
        """))
        session.commit()


@contextmanager
def get_session():
    if _scoped_session is None:
        init_db()

    session = _scoped_session()
    try:
        yield session
        session.commit()
    except Exception as e:
        session.rollback()
        logger.error("Database error, rolled back: %s", str(e))
        raise
    finally:
        session.close()


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=5))
def execute_with_retry(session, query, params=None):
    return session.execute(query, params or {})


def get_pool_status():
    if _engine is None:
        return {"status": "not_initialized"}

    pool = _engine.pool
    return {
        "pool_size": pool.size(),
        "checked_in": pool.checkedin(),
        "checked_out": pool.checkedout(),
        "overflow": pool.overflow(),
    }
