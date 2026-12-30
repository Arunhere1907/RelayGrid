from app.db.migrate import split_statements


def test_split_statements_ignores_empty_fragments():
    sql = """
    CREATE TABLE example (id integer PRIMARY KEY);
    ;
      
    INSERT INTO example (id) VALUES (1);
    """
    assert split_statements(sql) == [
        "CREATE TABLE example (id integer PRIMARY KEY)",
        "INSERT INTO example (id) VALUES (1)",
    ]
