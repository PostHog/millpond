"""Postgres credential handling shared by the DuckLake connection paths."""

import re
from collections.abc import Iterator
from contextlib import contextmanager

import duckdb

POSTGRES_SECRET_NAME = "millpond_catalog"

_LIBPQ_PASSWORD = re.compile(r"\bpassword\s*=\s*(?:'(?:\\.|[^'\\])*'|(?!')(?:\\.|[^\s\\])*)", re.I | re.S)


def redact_postgres_error(message: str, password: str | None) -> str:
    if password:
        # Errors can echo raw credentials, libpq values, or DuckDB SQL literals.
        libpq_password = password.replace("\\", "\\\\").replace("'", "\\'")
        sql_libpq_password = libpq_password.replace("'", "''")
        message = message.replace(f"password=''{sql_libpq_password}''", "password=***")
        variants = {password, libpq_password, sql_libpq_password, password.replace("'", "''")}
        for value in sorted(variants, key=len, reverse=True):
            message = message.replace(value, "***")
    return _LIBPQ_PASSWORD.sub("password=***", message)


@contextmanager
def redact_duckdb_postgres_errors(password: str | None) -> Iterator[None]:
    try:
        yield
    except duckdb.Error as exc:
        raise type(exc)(redact_postgres_error(str(exc), password)) from None


def create_postgres_secret(
    conn: duckdb.DuckDBPyConnection,
    *,
    host: str | None,
    port: str | None,
    database: str | None,
    username: str | None,
    password: str | None,
) -> None:
    options = {"HOST": host, "PORT": port, "DATABASE": database, "USER": username, "PASSWORD": password}
    fields = ", ".join(f"{key} '{value.replace("'", "''")}'" for key, value in options.items() if value is not None)
    conn.execute(f"CREATE OR REPLACE TEMPORARY SECRET {POSTGRES_SECRET_NAME} (TYPE postgres, {fields})")
