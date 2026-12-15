#!/usr/bin/env python3
"""Live verification for the isolated Webactueel pilot only."""
import json
import os
import uuid

import psycopg
from psycopg.errors import InsufficientPrivilege

WORKFLOW_ID = "WA-ECO-20261210-01"
TEST_TASK = "WA-PILOT-TEST-01"
EXPECTED = {
    "WA-UP-03": 3, "WA-UP-04": 4, "WA-UP-05": 3, "WA-UP-06": 3,
    "WA-UP-07": 3, "WA-UP-08": 4, "WA-UP-09": 1, TEST_TASK: None,
}


def check(label, condition):
    if not condition:
        raise AssertionError(label)
    print("PASS", label, flush=True)


def denied(conn, statement):
    try:
        conn.execute(statement)
    except InsufficientPrivilege:
        conn.rollback()
        return True
    conn.rollback()
    return False


def main():
    with (
        psycopg.connect(os.environ["WA_ATOMIC_ADMIN_DSN"], autocommit=True) as admin,
        psycopg.connect(os.environ["WA_ATOMIC_SUBMITTER_DSN"]) as submitter,
        psycopg.connect(os.environ["WA_ATOMIC_WORKER_DSN"]) as worker,
    ):
        admin.execute("SELECT pg_advisory_lock(hashtext('wa_atomic_pilot_verification'))")
        try:
            db = admin.execute("SELECT current_database(), current_user").fetchone()
            check("isolated pilot database", db[0] == "wa_atomic_pilot")
            check(
                "public cannot connect to pilot database",
                not admin.execute(
                    """SELECT COALESCE(bool_or(acl.grantee = 0 AND acl.privilege_type = 'CONNECT'), false)
                    FROM pg_database d
                    CROSS JOIN LATERAL aclexplode(COALESCE(d.datacl, acldefault('d', d.datdba))) acl
                    WHERE d.datname = current_database()"""
                ).fetchone()[0],
            )
            check(
                "public schema is not writable",
                not admin.execute(
                    """SELECT COALESCE(bool_or(acl.grantee = 0 AND acl.privilege_type = 'CREATE'), false)
                    FROM pg_namespace n
                    CROSS JOIN LATERAL aclexplode(COALESCE(n.nspacl, acldefault('n', n.nspowner))) acl
                    WHERE n.nspname = 'public'"""
                ).fetchone()[0],
            )

            roles = admin.execute(
                """
                SELECT rolname, rolcanlogin, rolsuper, rolcreatedb,
                       rolcreaterole, rolbypassrls
                FROM pg_roles
                WHERE rolname IN (
                    'wa_atomic_owner','wa_atomic_submitter','wa_atomic_worker'
                )
                ORDER BY rolname
                """
            ).fetchall()
            check("three restricted roles", len(roles) == 3)
            check(
                "owner NOLOGIN and app roles LOGIN",
                roles[0][1] is False and roles[1][1] is True and roles[2][1] is True,
            )
            check("all roles are non-privileged", all(not any(row[2:]) for row in roles))
            check(
                "application roles cannot create in pilot schema",
                not admin.execute(
                    """
                    SELECT has_schema_privilege('wa_atomic_submitter','wa_pilot','CREATE')
                        OR has_schema_privilege('wa_atomic_worker','wa_pilot','CREATE')
                    """
                ).fetchone()[0],
            )

            targets = dict(
                admin.execute(
                    "SELECT task_id, revision FROM wa_pilot.targets WHERE workflow_id = %s",
                    (WORKFLOW_ID,),
                ).fetchall()
            )
            check("pilot target inventory", set(targets) == set(EXPECTED))
            for task, revision in EXPECTED.items():
                if revision is not None:
                    check("baseline revision " + task, targets[task] == revision)

            check("submitter has no direct table access",
                  denied(submitter, "SELECT * FROM wa_pilot.targets"))
            check("worker has no direct table access",
                  denied(worker, "SELECT * FROM wa_pilot.targets"))
            check("submitter cannot execute worker function",
                  denied(submitter, "SELECT wa_pilot.apply_claim('WA-PILOT-VERIFY-DENIED')"))
            check("worker cannot execute submitter function",
                  denied(worker, "SELECT wa_pilot.submit_claim('{}'::jsonb)"))

            revision = targets[TEST_TASK]
            receipt = "WA-PILOT-VERIFY-" + uuid.uuid4().hex
            payload = {
                "receiptKey": receipt,
                "workflowId": WORKFLOW_ID,
                "taskId": TEST_TASK,
                "expectedRevision": revision,
            }
            accepted = submitter.execute(
                "SELECT wa_pilot.submit_claim(%s::jsonb)",
                (json.dumps(payload),),
            ).fetchone()[0]
            submitter.commit()
            check("submitter accepted synthetic test claim", accepted["decision"] == "accepted")

            applied = worker.execute(
                "SELECT wa_pilot.apply_claim(%s)", (receipt,)
            ).fetchone()[0]
            worker.commit()
            check("worker applied synthetic test claim", applied["decision"] == "applied")

            replay = submitter.execute(
                "SELECT wa_pilot.submit_claim(%s::jsonb)",
                (json.dumps(payload),),
            ).fetchone()[0]
            submitter.commit()
            repeated = worker.execute(
                "SELECT wa_pilot.apply_claim(%s)", (receipt,)
            ).fetchone()[0]
            worker.commit()
            check("exact receipt replay", replay["decision"] == "replay")
            check("effect is idempotent", repeated["decision"] == "already_applied")

            final_revision = admin.execute(
                "SELECT revision FROM wa_pilot.targets WHERE workflow_id=%s AND task_id=%s",
                (WORKFLOW_ID, TEST_TASK),
            ).fetchone()[0]
            counts = admin.execute(
                """
                SELECT
                  (SELECT count(*) FROM wa_pilot.receipts WHERE receipt_key=%s),
                  (SELECT count(*) FROM wa_pilot.jobs WHERE receipt_key=%s),
                  (SELECT count(*) FROM wa_pilot.effects WHERE receipt_key=%s),
                  (SELECT state FROM wa_pilot.jobs WHERE receipt_key=%s)
                """,
                (receipt,) * 4,
            ).fetchone()
            check("test target revision advanced exactly once", final_revision == revision + 1)
            check("one receipt, job and effect", counts == (1, 1, 1, "DONE"))
            check(
                "seven workflow target revisions unchanged",
                all(
                    admin.execute(
                        "SELECT revision FROM wa_pilot.targets WHERE workflow_id=%s AND task_id=%s",
                        (WORKFLOW_ID, task),
                    ).fetchone()[0] == EXPECTED[task]
                    for task in EXPECTED if EXPECTED[task] is not None
                ),
            )
            print("PILOT VERIFICATION PASSED", flush=True)
        finally:
            admin.execute("SELECT pg_advisory_unlock(hashtext('wa_atomic_pilot_verification'))")


if __name__ == "__main__":
    main()