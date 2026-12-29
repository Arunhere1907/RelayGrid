import os

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import URL, make_url
from sqlalchemy.orm import DeclarativeBase, sessionmaker

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")

if not DATABASE_URL:
    database_host = os.getenv("DATABASE_HOST")
    database_password = os.getenv("DATABASE_PASSWORD")
    if not database_host or not database_password:
        raise RuntimeError("DATABASE_URL or DATABASE_HOST and DATABASE_PASSWORD must be configured")
    DATABASE_URL = URL.create(
        drivername="postgresql+psycopg",
        username=os.getenv("DATABASE_USER", "relaygrid"),
        password=database_password,
        host=database_host,
        port=int(os.getenv("DATABASE_PORT", "5432")),
        database=os.getenv("DATABASE_NAME", "relaygrid"),
    ).render_as_string(hide_password=False)


def build_engine_connect_args(database_url: str) -> dict[str, object]:
    """Return bounded PostgreSQL connection and query timeout options (empty for SQLite)."""
    if not make_url(database_url).drivername.startswith("postgresql"):
        return {}
    connect_timeout = max(1, int(os.getenv("DB_CONNECT_TIMEOUT_SECONDS", "5")))
    statement_timeout_ms = max(0, int(os.getenv("DB_STATEMENT_TIMEOUT_MS", "30000")))
    lock_timeout_ms = max(0, int(os.getenv("DB_LOCK_TIMEOUT_MS", "5000")))
    return {
        "connect_timeout": connect_timeout,
        "options": f"-c statement_timeout={statement_timeout_ms} -c lock_timeout={lock_timeout_ms}",
    }


engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    pool_size=int(os.getenv("DB_POOL_SIZE", "5")),
    max_overflow=int(os.getenv("DB_MAX_OVERFLOW", "10")),
    pool_recycle=int(os.getenv("DB_POOL_RECYCLE_SECONDS", "1800")),
    connect_args=build_engine_connect_args(DATABASE_URL),
)

SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,
    autocommit=False,
)


class Base(DeclarativeBase):
    pass


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
