from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.orm import DeclarativeBase, sessionmaker

from app.settings import get_settings

_db_settings = get_settings().database
DATABASE_URL = _db_settings.url

_engine_kwargs: dict[str, object] = {"pool_pre_ping": True}
if make_url(DATABASE_URL).get_backend_name() != "sqlite":
    _engine_kwargs.update(
        pool_size=_db_settings.pool_size,
        max_overflow=_db_settings.max_overflow,
        pool_recycle=_db_settings.pool_recycle_seconds,
    )

engine = create_engine(DATABASE_URL, **_engine_kwargs)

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
