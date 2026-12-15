#!/usr/bin/env python3
"""Provision and verify the pilot adapter inside the disposable CI PostgreSQL service."""
import os
import secrets
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

ROOT = Path(__file__).resolve().parent


def main():
    host = os.environ["PGHOST"]
    port = int(os.environ["PGPORT"])
    admin_password = os.environ["PGPASSWORD"]
    submitter_password = secrets.token_urlsafe(48)
    worker_password = secrets.token_urlsafe(48)

    with psycopg.connect(
        host=host, port=port, dbname="postgres", user="postgres",
        password=admin_password, autocommit=True,
    ) as admin:
        admin.execute(
            "CREATE ROLE wa_atomic_owner NOLOGIN NOSUPERUSER NOCREATEDB "
            "NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT"
        )
        for role, password in (
            ("wa_atomic_submitter", submitter_password),
            ("wa_atomic_worker", worker_password),
        ):
            admin.execute(
                sql.SQL(
                    "CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
                    "NOREPLICATION NOBYPASSRLS NOINHERIT PASSWORD {}"
                ).format(sql.Identifier(role), sql.Literal(password))
            )
        admin.execute(
            sql.SQL("CREATE DATABASE wa_atomic_pilot OWNER {}").format(
                sql.Identifier("wa_atomic_owner")
            )
        )
        admin.execute("REVOKE ALL ON DATABASE wa_atomic_pilot FROM PUBLIC")
        admin.execute(
            "GRANT CONNECT ON DATABASE wa_atomic_pilot "
            "TO wa_atomic_owner, wa_atomic_submitter, wa_atomic_worker"
        )

    install = (ROOT / "install.sql").read_text()
    schema = (ROOT / "schema.sql").read_text()
    schema = "\n".join(
        line for line in schema.splitlines()
        if not line.startswith("\\restrict ") and not line.startswith("\\unrestrict ")
    )
    install = install.replace("\\set ON_ERROR_STOP on\n", "")
    install = install.replace("\\ir schema.sql", schema)
    if "\\ir " in install or "\\set " in install:
        raise AssertionError("Unexpected psql meta-command in pilot installer")

    with psycopg.connect(
        host=host, port=port, dbname="wa_atomic_pilot",
        user="postgres", password=admin_password, autocommit=True,
    ) as owner:
        owner.execute(install, prepare=False)

    common = dict(host=host, port=port, dbname="wa_atomic_pilot", connect_timeout=5)
    os.environ["WA_ATOMIC_ADMIN_DSN"] = make_conninfo(
        **common, user="postgres", password=admin_password
    )
    os.environ["WA_ATOMIC_SUBMITTER_DSN"] = make_conninfo(
        **common, user="wa_atomic_submitter", password=submitter_password
    )
    os.environ["WA_ATOMIC_WORKER_DSN"] = make_conninfo(
        **common, user="wa_atomic_worker", password=worker_password
    )

    from verify_pilot import main as verify
    verify()


if __name__ == "__main__":
    main()