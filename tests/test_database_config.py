from app.db.database import build_engine_connect_args


def test_sqlite_url_omits_postgres_timeout_args():
    assert build_engine_connect_args("sqlite:///./local.db") == {}
    assert build_engine_connect_args("sqlite://") == {}


def test_postgres_url_sets_bounded_timeout_args(monkeypatch):
    monkeypatch.setenv("DB_CONNECT_TIMEOUT_SECONDS", "7")
    monkeypatch.setenv("DB_STATEMENT_TIMEOUT_MS", "15000")
    monkeypatch.setenv("DB_LOCK_TIMEOUT_MS", "2500")

    args = build_engine_connect_args("postgresql+psycopg://relaygrid:secret@localhost:5432/relaygrid")
    assert args == {
        "connect_timeout": 7,
        "options": "-c statement_timeout=15000 -c lock_timeout=2500",
    }


def test_postgres_url_options_are_preserved_with_timeout_args():
    args = build_engine_connect_args(
        "postgresql+psycopg://relaygrid:secret@localhost:5432/relaygrid"
        "?options=-csearch_path%3Drelaygrid_test"
    )
    assert args["options"] == (
        "-csearch_path=relaygrid_test -c statement_timeout=30000 -c lock_timeout=5000"
    )
