"""Targeted synthetic PostgreSQL interruption/recovery test; isolated CI only."""
import json
import os
import re
import secrets
import subprocess
import sys
import time

import psycopg
from psycopg import sql
from acceptance import DB, ROLES, ROOT, apply, check, connect, payload, require_scope, state, submit


def scope():
    require_scope()
    assert os.environ.get("GITHUB_REPOSITORY", "").lower() == "yolol100/postgres-n8n-atomic-ci"
    assert os.environ.get("GITHUB_EVENT_NAME") == "workflow_dispatch"
    assert os.environ.get("GITHUB_REF") == "refs/heads/test/isolated-recovery-20261210"
    assert os.environ.get("SERVICE_NETWORK", "").startswith("github_network_")
    assert re.fullmatch(r"[a-f0-9]{64}", os.environ.get("SERVICE_CONTAINER", ""))


def command(*args):
    r = subprocess.run(args, capture_output=True, text=True, timeout=45)
    if r.returncode:
        raise AssertionError("Isolated service command failed: " + args[1])
    return r.stdout.strip()


def inspect_service(require_original_port=True):
    cid = os.environ["SERVICE_CONTAINER"]
    info = json.loads(command("docker", "inspect", cid))[0]
    env = set(info["Config"]["Env"])
    ports = info["NetworkSettings"]["Ports"].get("5432/tcp") or []
    assert info["Id"] == cid and info["Config"]["Image"] == "postgres:17"
    assert info["State"]["Running"]
    assert os.environ["SERVICE_NETWORK"] in info["NetworkSettings"]["Networks"]
    assert {"POSTGRES_DB=atomic_ci", "POSTGRES_USER=postgres",
            "POSTGRES_PASSWORD=disposable-ci-fixture-only"} <= env
    if require_original_port:
        assert any(p["HostPort"] == os.environ["PGPORT"] for p in ports)
    return cid


def refresh_service_port(cid):
    assert inspect_service(require_original_port=False) == cid
    info = json.loads(command("docker", "inspect", cid))[0]
    assert info["Id"] == cid and info["State"]["Running"]
    ports = info["NetworkSettings"]["Ports"].get("5432/tcp") or []
    candidates = {p["HostPort"] for p in ports if p["HostIp"] in ("0.0.0.0", "127.0.0.1", "::")}
    assert len(candidates) == 1
    port = candidates.pop()
    assert port.isdigit() and 1 <= int(port) <= 65535
    changed = port != os.environ["PGPORT"]
    os.environ["PGPORT"] = port
    check("rediscovered exact isolated service port", inspect_service() == cid)
    print("CI dynamic port changed:", changed, flush=True)


def cluster_id(admin):
    return str(admin.execute("SELECT system_identifier FROM pg_control_system()").fetchone()[0])


def connection_lost(conn):
    try:
        conn.execute("SELECT 1")
    except psycopg.OperationalError:
        return True
    return False


def recover_in_new_process(key, expected, passwords):
    r = subprocess.run(
        [sys.executable, __file__, "--resume", key],
        env=dict(os.environ, FIXTURE_CHILD_PASSWORD=passwords["worker"]),
        capture_output=True, text=True, timeout=20)
    return r.returncode == 0 and r.stdout.strip() == expected


def backend_interruption(admin, s, passwords, phase):
    key = "demo-backend-" + phase
    assert submit(s, payload(key))["decision"] == "accepted"
    w = connect(ROLES["worker"], passwords["worker"], False)
    try:
        assert apply(w, key)["decision"] == "applied"
        if phase == "after":
            w.commit()
        expected = (1, 1, 0, "PENDING") if phase == "before" else (1, 1, 1, "DONE")
        check("backend state before interruption " + phase, state(admin, key) == expected)
        pid = w.info.backend_pid
        identity = admin.execute(
            "SELECT datname, usename, backend_type FROM pg_stat_activity WHERE pid=%s",
            (pid,)).fetchone()
        check("exact isolated worker identity " + phase, identity == (DB, ROLES["worker"], "client backend")
              and pid != admin.info.backend_pid)
        check("terminate exact worker backend " + phase,
              admin.execute("SELECT pg_terminate_backend(%s, 5000)", (pid,)).fetchone()[0])
        check("real connection loss " + phase, connection_lost(w))
        check("transaction outcome after interruption " + phase, state(admin, key) == expected)
    finally:
        w.close()
    decision = "applied" if phase == "before" else "already_applied"
    check("automatic recovery in fresh process " + phase,
          recover_in_new_process(key, decision, passwords))
    check("one persisted effect after recovery " + phase, state(admin, key) == (1, 1, 1, "DONE"))


def wait_ready():
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            return connect("postgres", os.environ["PGPASSWORD"])
        except psycopg.OperationalError:
            time.sleep(1)
    raise AssertionError("Isolated service did not recover")


def service_interruption(admin, s, passwords, cid, identity):
    before, after = "demo-service-before", "demo-service-after"
    assert submit(s, payload(before))["decision"] == "accepted"
    assert submit(s, payload(after))["decision"] == "accepted"
    with connect(ROLES["worker"], passwords["worker"]) as committed:
        assert apply(committed, after)["decision"] == "applied"
    pending = connect(ROLES["worker"], passwords["worker"], False)
    try:
        assert apply(pending, before)["decision"] == "applied"
        check("pre-crash uncommitted and committed state",
              state(admin, before) == (1, 1, 0, "PENDING") and
              state(admin, after) == (1, 1, 1, "DONE"))
        # Re-bind the target immediately before the destructive fixture operation.
        assert inspect_service() == cid
        inside = command("docker", "exec", cid, "psql", "-U", "postgres", "-d", DB,
                         "-Atc", "SELECT system_identifier FROM pg_control_system()")
        check("database cluster bound to exact CI service", inside == identity)
        try:
            command("docker", "kill", "--signal=KILL", cid)
            check("abrupt isolated PostgreSQL service stop",
                  command("docker", "inspect", "--format", "{{.State.Running}}", cid) == "false")
            try:
                unexpected = connect("postgres", os.environ["PGPASSWORD"])
            except psycopg.OperationalError:
                down = True
            else:
                unexpected.close()
                down = False
            check("new connection rejected during outage", down)
            check("existing connection lost during outage", connection_lost(pending))
        finally:
            # The service has a disposable runner-managed volume. Never remove or change it.
            if command("docker", "inspect", "--format", "{{.State.Running}}", cid) == "false":
                command("docker", "start", cid)
    finally:
        pending.close()
    refresh_service_port(cid)
    with wait_ready() as recovered:
        check("same PostgreSQL cluster recovered", cluster_id(recovered) == identity)
        check("uncommitted transaction rolled back after server crash",
              state(recovered, before) == (1, 1, 0, "PENDING"))
        check("committed effect persisted after server crash",
              state(recovered, after) == (1, 1, 1, "DONE"))
        check("pending task resumed in new process", recover_in_new_process(before, "applied", passwords))
        check("completed task not repeated in new process",
              recover_in_new_process(after, "already_applied", passwords))
        check("exactly one effect per task after server recovery",
              all(state(recovered, k) == (1, 1, 1, "DONE") for k in (before, after)))
        counts = recovered.execute(
            "SELECT (SELECT count(*) FROM fixture.receipts),"
            "(SELECT count(*) FROM fixture.jobs),(SELECT count(*) FROM fixture.effects),"
            "(SELECT count(*) FROM fixture.jobs WHERE state<>'DONE')").fetchone()
        check("final ledger invariants", counts == (4, 4, 4, 0))


def main():
    scope()
    cid = inspect_service()
    passwords = {role: secrets.token_hex(24) for role in ROLES}
    admin = connect("postgres", os.environ["PGPASSWORD"])
    s = None
    try:
        check("fresh restricted PostgreSQL 17 CI target", admin.execute(
            "SELECT current_database()='atomic_ci' AND current_setting('server_version_num')::int"
            " BETWEEN 170000 AND 179999 AND NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname='fixture')"
            " AND NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname LIKE 'fixture_%')").fetchone()[0])
        identity = cluster_id(admin)
        for role, name in ROLES.items():
            admin.execute(sql.SQL(
                "CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT PASSWORD {}"
            ).format(sql.Identifier(name), sql.Literal(passwords[role])))
        admin.execute("GRANT CREATE ON DATABASE atomic_ci TO fixture_owner")
        with connect(ROLES["owner"], passwords["owner"]) as owner:
            owner.execute((ROOT / "schema.sql").read_text(), prepare=False)
        s = connect(ROLES["submitter"], passwords["submitter"])
        for phase in ("before", "after"):
            backend_interruption(admin, s, passwords, phase)
        service_interruption(admin, s, passwords, cid, identity)
        print("RECOVERY ACCEPTANCE PASSED", flush=True)
    finally:
        if s is not None:
            s.close()
        admin.close()


if __name__ == "__main__":
    try:
        if len(sys.argv) == 3 and sys.argv[1] == "--resume":
            scope()
            assert re.fullmatch(r"demo-(backend|service)-(before|after)", sys.argv[2])
            with connect(ROLES["worker"], os.environ["FIXTURE_CHILD_PASSWORD"]) as worker:
                print(apply(worker, sys.argv[2])["decision"], flush=True)
        elif len(sys.argv) == 1:
            main()
        else:
            sys.exit(2)
    except Exception as exc:
        print("FAILED:", type(exc).__name__, str(exc) if isinstance(exc, AssertionError) else "", flush=True)
        sys.exit(1)
