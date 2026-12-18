# Isolated WA Atomic Pilot

This directory is the pilot adapter for PR #3. The existing synthetic CI fixture
in the repository root remains separate and unchanged.

## Database contract

- Database: `wa_atomic_pilot`
- Owner: `wa_atomic_owner` (`NOLOGIN`)
- Submitter: `wa_atomic_submitter` (only `wa_pilot.submit_claim(jsonb)`)
- Worker: `wa_atomic_worker` (only `wa_pilot.apply_claim(text)`)
- Schema: `wa_pilot`
- Workflow: `WA-ECO-20261210-01`
- Seven live targets: `WA-UP-03` through `WA-UP-09`
- Synthetic test target: `WA-PILOT-TEST-01`

`install.sql` is for a fresh, isolated pilot database only. It refuses to run
unless the current database and effective role are the pilot database and
owner. It assumes the database and the three least-privilege roles have already
been provisioned. Do not run it against the existing populated pilot database.

## Verify the live pilot

Install `psycopg[binary]` in the operator environment and provide three DSNs
through `WA_ATOMIC_ADMIN_DSN`, `WA_ATOMIC_SUBMITTER_DSN`, and
`WA_ATOMIC_WORKER_DSN`. Run `python3 verify_pilot.py`.

The verifier performs a real synthetic claim/apply/replay cycle only against
`WA-PILOT-TEST-01`. It increments that test target's revision once per run.
It verifies role boundaries and confirms the seven workflow target revisions
are unchanged. It does not publish, schedule, or trigger any n8n workflow.