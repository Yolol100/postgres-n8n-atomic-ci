-- Install only into the isolated wa_atomic_pilot database.
-- Run with psql as an administrator that may SET ROLE wa_atomic_owner.
\set ON_ERROR_STOP on
BEGIN;
SET ROLE wa_atomic_owner;
DO $guard$
BEGIN
  IF current_database() <> 'wa_atomic_pilot' OR current_user <> 'wa_atomic_owner' THEN
    RAISE EXCEPTION 'Dedicated pilot database and owner role required';
  END IF;
  IF (SELECT count(*) FROM pg_catalog.pg_roles
      WHERE rolname IN ('wa_atomic_owner','wa_atomic_submitter','wa_atomic_worker')
        AND NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolbypassrls OR rolreplication)) <> 3 THEN
    RAISE EXCEPTION 'Least-privilege pilot roles required';
  END IF;
  IF (SELECT rolcanlogin FROM pg_catalog.pg_roles WHERE rolname='wa_atomic_owner') IS DISTINCT FROM false THEN
    RAISE EXCEPTION 'Owner role must be NOLOGIN';
  END IF;
  IF (SELECT count(*) FROM pg_catalog.pg_roles WHERE
      (rolname='wa_atomic_owner' AND rolcanlogin=false) OR
      (rolname IN ('wa_atomic_submitter','wa_atomic_worker') AND rolcanlogin=true)) <> 3 THEN
    RAISE EXCEPTION 'Submitter and worker roles must be LOGIN';
  END IF;
  IF pg_catalog.pg_has_role('wa_atomic_submitter','wa_atomic_owner','MEMBER')
     OR pg_catalog.pg_has_role('wa_atomic_worker','wa_atomic_owner','MEMBER')
     OR pg_catalog.pg_has_role('wa_atomic_submitter','wa_atomic_worker','MEMBER')
     OR pg_catalog.pg_has_role('wa_atomic_worker','wa_atomic_submitter','MEMBER') THEN
    RAISE EXCEPTION 'Separated submitter and worker roles required';
  END IF;
END
$guard$;
\ir schema.sql
INSERT INTO wa_pilot.targets(workflow_id,task_id,revision) VALUES
 ('WA-ECO-20261210-01','WA-UP-03',3),
 ('WA-ECO-20261210-01','WA-UP-04',4),
 ('WA-ECO-20261210-01','WA-UP-05',3),
 ('WA-ECO-20261210-01','WA-UP-06',3),
 ('WA-ECO-20261210-01','WA-UP-07',3),
 ('WA-ECO-20261210-01','WA-UP-08',4),
 ('WA-ECO-20261210-01','WA-UP-09',1),
 ('WA-ECO-20261210-01','WA-PILOT-TEST-01',0);
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA wa_pilot FROM PUBLIC, wa_atomic_submitter, wa_atomic_worker;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA wa_pilot FROM PUBLIC, wa_atomic_submitter, wa_atomic_worker;
GRANT USAGE ON SCHEMA wa_pilot TO wa_atomic_submitter, wa_atomic_worker;
GRANT EXECUTE ON FUNCTION wa_pilot.submit_claim(jsonb) TO wa_atomic_submitter;
GRANT EXECUTE ON FUNCTION wa_pilot.apply_claim(text) TO wa_atomic_worker;
COMMIT;