-- Standalone synthetic fixture. Never run against an existing database.
BEGIN;
DO $guard$
BEGIN
 IF current_database() <> 'atomic_ci' OR current_user <> 'fixture_owner' THEN
   RAISE EXCEPTION 'Dedicated CI database and owner required';
 END IF;
 IF (SELECT count(*) FROM pg_catalog.pg_roles WHERE rolname IN ('fixture_owner','fixture_submitter','fixture_worker') AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolbypassrls OR rolreplication)) <> 3 THEN
   RAISE EXCEPTION 'Restricted roles required';
 END IF;
 IF pg_catalog.pg_has_role('fixture_submitter','fixture_owner','MEMBER') OR pg_catalog.pg_has_role('fixture_worker','fixture_owner','MEMBER') OR pg_catalog.pg_has_role('fixture_submitter','fixture_worker','MEMBER') OR pg_catalog.pg_has_role('fixture_worker','fixture_submitter','MEMBER') THEN
   RAISE EXCEPTION 'Separated roles required';
 END IF;
END
$guard$;
CREATE SCHEMA fixture AUTHORIZATION fixture_owner;
REVOKE ALL ON SCHEMA fixture FROM PUBLIC;
-- Shared revision for distinct synthetic receipt keys; legacy unscoped fixtures are preserved.
CREATE TABLE fixture.targets (
 target_id text PRIMARY KEY CHECK (target_id IN ('demo-target-a','demo-target-b','demo-target-native')),
 revision bigint NOT NULL DEFAULT 0 CHECK (revision>=0)
);
INSERT INTO fixture.targets(target_id) VALUES ('demo-target-a'),('demo-target-b'),('demo-target-native');
CREATE TABLE fixture.receipts (
 receipt_key text PRIMARY KEY CHECK (receipt_key ~ '^demo-[A-Za-z0-9_-]{1,60}$'),
 fingerprint jsonb NOT NULL
);
CREATE TABLE fixture.jobs (
 receipt_key text PRIMARY KEY REFERENCES fixture.receipts(receipt_key),
 state text NOT NULL DEFAULT 'PENDING' CHECK (state IN ('PENDING','DONE')),
 completed_at timestamptz,
 target_id text REFERENCES fixture.targets(target_id),
 expected_revision bigint CHECK (expected_revision>=0),
 CHECK ((target_id IS NULL) = (expected_revision IS NULL)),
 CHECK ((state='DONE') = (completed_at IS NOT NULL))
);
CREATE UNIQUE INDEX one_pending_job_per_target ON fixture.jobs(target_id)
 WHERE state='PENDING' AND target_id IS NOT NULL;
CREATE TABLE fixture.effects (
 receipt_key text PRIMARY KEY REFERENCES fixture.receipts(receipt_key),
 effect jsonb NOT NULL
);
CREATE FUNCTION fixture.submit(p jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, fixture, pg_temp AS $fn$
DECLARE k text; f jsonb; prior jsonb; inserted int; decision text; job_state text;
 target_name text; wanted_revision bigint; observed_revision bigint;
BEGIN
 IF current_setting('transaction_isolation') <> 'read committed' THEN
   RAISE EXCEPTION 'READ COMMITTED required' USING ERRCODE='25000';
 END IF;
 IF p IS NULL OR jsonb_typeof(p) IS DISTINCT FROM 'object' THEN
   RETURN jsonb_build_object('accepted',false,'decision','invalid_id');
 END IF;
 k:=p->>'receiptKey';
 IF jsonb_typeof(p->'receiptKey') IS DISTINCT FROM 'string' OR k IS NULL OR k !~ '^demo-[A-Za-z0-9_-]{1,60}$' THEN decision:='invalid_id';
 ELSIF p->>'workflowId' IS DISTINCT FROM 'demo-workflow' THEN decision:='wrong_workflow';
 ELSIF p->>'revision' IS DISTINCT FROM 'demo-v1' THEN decision:='stale_revision';
 ELSIF p->>'criterion'='deferred-demo' THEN decision:='deferred';
 ELSIF p->>'criterion' IS DISTINCT FROM 'atomic-demo' THEN decision:='unknown_criterion';
 ELSIF p->>'status' IS NULL OR p->>'status' NOT IN ('PASS','BLOCKED','PARTIAL') THEN decision:='invalid_status';
 ELSIF jsonb_typeof(p->'proof') IS DISTINCT FROM 'string' OR btrim(coalesce(p->>'proof',''))='' OR length(p->>'proof')>4096 THEN decision:='missing_proof';
 ELSIF p->>'proofHash' IS DISTINCT FROM repeat('a',64) THEN decision:='wrong_hash';
 END IF;
 IF decision IS NOT NULL THEN RETURN jsonb_build_object('receiptKey',k,'accepted',false,'decision',decision); END IF;
 -- Fixed expected hash is synthetic, not authentication of evidence.
 f:=jsonb_build_object('workflowId',p->'workflowId','revision',p->'revision','criterion',p->'criterion','status',p->'status','proof',p->'proof','proofHash',p->'proofHash');
 -- Same receipt ledger and least-privilege submitter, now with optional scoped claims.
 IF p ? 'target' OR p ? 'expectedRevision' THEN
   target_name:=p->>'target';
   IF jsonb_typeof(p->'target') IS DISTINCT FROM 'string' OR target_name IS NULL
      OR target_name NOT IN ('demo-target-a','demo-target-b','demo-target-native') THEN
     RETURN jsonb_build_object('receiptKey',k,'accepted',false,'decision','invalid_target');
   END IF;
   IF jsonb_typeof(p->'expectedRevision') IS DISTINCT FROM 'number'
      OR coalesce(p->>'expectedRevision','') !~ '^(0|[1-9][0-9]{0,8})$' THEN
     RETURN jsonb_build_object('receiptKey',k,'accepted',false,'decision','invalid_target_revision');
   END IF;
   wanted_revision:=(p->>'expectedRevision')::bigint;
   f:=f||jsonb_build_object('target',target_name,'expectedRevision',wanted_revision);
   -- Serialize competing keys on this target only.
   SELECT t.revision INTO STRICT observed_revision FROM fixture.targets t
    WHERE t.target_id=target_name FOR UPDATE;
   -- Exact prior receipts remain reconcilable even after the revision advances.
   SELECT r.fingerprint INTO prior FROM fixture.receipts r WHERE r.receipt_key=k;
   IF FOUND THEN
     SELECT j.state INTO STRICT job_state FROM fixture.jobs j WHERE j.receipt_key=k;
     RETURN jsonb_build_object('receiptKey',k,'accepted',false,
       'decision',CASE WHEN prior=f THEN 'replay' ELSE 'conflict' END,'jobState',job_state);
   END IF;
   IF observed_revision<>wanted_revision THEN
     RETURN jsonb_build_object('receiptKey',k,'accepted',false,'decision','stale_revision');
   END IF;
   IF EXISTS(SELECT 1 FROM fixture.jobs j WHERE j.target_id=target_name AND j.state='PENDING') THEN
     RETURN jsonb_build_object('receiptKey',k,'accepted',false,'decision','target_conflict');
   END IF;
 END IF;
 INSERT INTO fixture.receipts(receipt_key,fingerprint) VALUES(k,f) ON CONFLICT(receipt_key) DO NOTHING;
 GET DIAGNOSTICS inserted=ROW_COUNT;
 IF inserted=1 THEN
   INSERT INTO fixture.jobs(receipt_key,target_id,expected_revision) VALUES(k,target_name,wanted_revision);
   decision:='accepted';
 ELSE
   SELECT r.fingerprint INTO STRICT prior FROM fixture.receipts r WHERE r.receipt_key=k;
   decision:=CASE WHEN prior=f THEN 'replay' ELSE 'conflict' END;
 END IF;
 SELECT j.state INTO STRICT job_state FROM fixture.jobs j WHERE j.receipt_key=k;
 RETURN jsonb_build_object('receiptKey',k,'accepted',decision='accepted','decision',decision,'jobState',job_state);
END
$fn$;
CREATE FUNCTION fixture.apply_one(k text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, fixture, pg_temp AS $fn$
DECLARE selected_key text; job_state text; target_name text;
 wanted_revision bigint; observed_revision bigint; changed int;
BEGIN
 IF current_setting('transaction_isolation') <> 'read committed' THEN
   RAISE EXCEPTION 'READ COMMITTED required' USING ERRCODE='25000';
 END IF;
 IF k IS NULL OR k !~ '^demo-[A-Za-z0-9_-]{1,60}$' THEN
   RETURN jsonb_build_object('decision','invalid_id');
 END IF;
 SELECT j.receipt_key,j.state,j.target_id,j.expected_revision
 INTO selected_key,job_state,target_name,wanted_revision FROM fixture.jobs j
 WHERE j.receipt_key=k FOR UPDATE;
 IF selected_key IS NULL THEN RETURN jsonb_build_object('decision','missing_job'); END IF;
 IF job_state='DONE' THEN RETURN jsonb_build_object('decision','already_applied','receiptKey',k); END IF;
 IF target_name IS NOT NULL THEN
   SELECT t.revision INTO STRICT observed_revision FROM fixture.targets t
    WHERE t.target_id=target_name FOR UPDATE;
   IF observed_revision<>wanted_revision THEN
     RETURN jsonb_build_object('decision','stale_revision','receiptKey',k);
   END IF;
   UPDATE fixture.targets SET revision=revision+1
    WHERE target_id=target_name AND revision=wanted_revision;
   GET DIAGNOSTICS changed=ROW_COUNT;
   IF changed<>1 THEN RAISE EXCEPTION 'Target revision compare-and-swap failed'; END IF;
 END IF;
 INSERT INTO fixture.effects(receipt_key,effect) VALUES(k,jsonb_build_object('type','synthetic_effect','receiptKey',k));
 UPDATE fixture.jobs SET state='DONE',completed_at=clock_timestamp() WHERE receipt_key=k;
 RETURN jsonb_build_object('decision','applied','receiptKey',k);
END
$fn$;
REVOKE ALL ON ALL TABLES IN SCHEMA fixture FROM PUBLIC, fixture_submitter, fixture_worker;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA fixture FROM PUBLIC, fixture_submitter, fixture_worker;
GRANT USAGE ON SCHEMA fixture TO fixture_submitter, fixture_worker;
GRANT EXECUTE ON FUNCTION fixture.submit(jsonb) TO fixture_submitter;
GRANT EXECUTE ON FUNCTION fixture.apply_one(text) TO fixture_worker;
COMMIT;
