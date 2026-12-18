--
-- PostgreSQL database dump
--


-- Dumped from database version 17.12 (Debian 17.12-1.pgdg13+1)
-- Dumped by pg_dump version 17.12 (Debian 17.12-1.pgdg13+1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: wa_pilot; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA wa_pilot;


--
-- Name: apply_claim(text); Type: FUNCTION; Schema: wa_pilot; Owner: -
--

CREATE FUNCTION wa_pilot.apply_claim(k text) RETURNS jsonb
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'wa_pilot', 'pg_temp'
    AS $_$
DECLARE selected_key text; job_state text; wf text; task_name text;
 wanted_revision bigint; observed_revision bigint; changed int;
BEGIN
 IF current_setting('transaction_isolation') <> 'read committed' THEN
  RAISE EXCEPTION 'READ COMMITTED required' USING ERRCODE='25000';
 END IF;
 IF k IS NULL OR k !~ '^WA-[A-Za-z0-9_-]{1,100}$' THEN
  RETURN jsonb_build_object('decision','invalid_id');
 END IF;
 SELECT j.receipt_key,j.state,j.workflow_id,j.task_id,j.expected_revision
 INTO selected_key,job_state,wf,task_name,wanted_revision
 FROM wa_pilot.jobs j WHERE j.receipt_key=k FOR UPDATE;
 IF selected_key IS NULL THEN RETURN jsonb_build_object('decision','missing_job'); END IF;
 IF job_state='DONE' THEN RETURN jsonb_build_object('decision','already_applied','receiptKey',k); END IF;
 SELECT t.revision INTO STRICT observed_revision FROM wa_pilot.targets t
  WHERE t.workflow_id=wf AND t.task_id=task_name FOR UPDATE;
 IF observed_revision<>wanted_revision THEN
  RETURN jsonb_build_object('decision','stale_revision','receiptKey',k);
 END IF;
 UPDATE wa_pilot.targets SET revision=revision+1
  WHERE workflow_id=wf AND task_id=task_name AND revision=wanted_revision;
 GET DIAGNOSTICS changed=ROW_COUNT;
 IF changed<>1 THEN RAISE EXCEPTION 'Target revision compare-and-swap failed'; END IF;
 INSERT INTO wa_pilot.effects(receipt_key,effect)
 VALUES(k,jsonb_build_object('type','synthetic_pilot_effect','receiptKey',k,'workflowId',wf,'taskId',task_name));
 UPDATE wa_pilot.jobs SET state='DONE',completed_at=clock_timestamp() WHERE receipt_key=k;
 RETURN jsonb_build_object('decision','applied','receiptKey',k,'taskId',task_name,'revision',wanted_revision+1);
END
$_$;


--
-- Name: submit_claim(jsonb); Type: FUNCTION; Schema: wa_pilot; Owner: -
--

CREATE FUNCTION wa_pilot.submit_claim(p jsonb) RETURNS jsonb
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'wa_pilot', 'pg_temp'
    AS $_$
DECLARE k text; f jsonb; prior jsonb; job_state text;
 task_name text; wf text; wanted_revision bigint; observed_revision bigint;
BEGIN
 IF current_setting('transaction_isolation') <> 'read committed' THEN
  RAISE EXCEPTION 'READ COMMITTED required' USING ERRCODE='25000';
 END IF;
 IF p IS NULL OR jsonb_typeof(p) IS DISTINCT FROM 'object' THEN
  RETURN jsonb_build_object('accepted',false,'decision','invalid_payload');
 END IF;
 k:=p->>'receiptKey'; wf:=p->>'workflowId'; task_name:=p->>'taskId';
 IF jsonb_typeof(p->'receiptKey') IS DISTINCT FROM 'string' OR k IS NULL OR k !~ '^WA-[A-Za-z0-9_-]{1,100}$' THEN
  RETURN jsonb_build_object('receiptKey',k,'accepted',false,'decision','invalid_id');
 END IF;
 IF wf IS DISTINCT FROM 'WA-ECO-20261210-01' THEN
  RETURN jsonb_build_object('receiptKey',k,'accepted',false,'decision','wrong_workflow');
 END IF;
 IF jsonb_typeof(p->'taskId') IS DISTINCT FROM 'string' OR task_name IS NULL THEN
  RETURN jsonb_build_object('receiptKey',k,'accepted',false,'decision','invalid_target');
 END IF;
 IF jsonb_typeof(p->'expectedRevision') IS DISTINCT FROM 'number'
    OR coalesce(p->>'expectedRevision','') !~ '^(0|[1-9][0-9]{0,8})$' THEN
  RETURN jsonb_build_object('receiptKey',k,'accepted',false,'decision','invalid_target_revision');
 END IF;
 wanted_revision:=(p->>'expectedRevision')::bigint;
 f:=p;
 SELECT t.revision INTO observed_revision FROM wa_pilot.targets t
  WHERE t.workflow_id=wf AND t.task_id=task_name FOR UPDATE;
 IF NOT FOUND THEN
  RETURN jsonb_build_object('receiptKey',k,'accepted',false,'decision','invalid_target');
 END IF;
 SELECT r.fingerprint INTO prior FROM wa_pilot.receipts r WHERE r.receipt_key=k;
 IF FOUND THEN
  SELECT j.state INTO STRICT job_state FROM wa_pilot.jobs j WHERE j.receipt_key=k;
  RETURN jsonb_build_object('receiptKey',k,'accepted',false,
    'decision',CASE WHEN prior=f THEN 'replay' ELSE 'conflict' END,'jobState',job_state);
 END IF;
 IF observed_revision<>wanted_revision THEN
  RETURN jsonb_build_object('receiptKey',k,'accepted',false,'decision','stale_revision');
 END IF;
 IF EXISTS(SELECT 1 FROM wa_pilot.jobs j WHERE j.workflow_id=wf AND j.task_id=task_name AND j.state='PENDING') THEN
  RETURN jsonb_build_object('receiptKey',k,'accepted',false,'decision','target_conflict');
 END IF;
 INSERT INTO wa_pilot.receipts(receipt_key,fingerprint) VALUES(k,f);
 INSERT INTO wa_pilot.jobs(receipt_key,workflow_id,task_id,expected_revision)
 VALUES(k,wf,task_name,wanted_revision);
 RETURN jsonb_build_object('receiptKey',k,'accepted',true,'decision','accepted','jobState','PENDING');
END
$_$;


SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: effects; Type: TABLE; Schema: wa_pilot; Owner: -
--

CREATE TABLE wa_pilot.effects (
    receipt_key text NOT NULL,
    effect jsonb NOT NULL
);


--
-- Name: jobs; Type: TABLE; Schema: wa_pilot; Owner: -
--

CREATE TABLE wa_pilot.jobs (
    receipt_key text NOT NULL,
    workflow_id text NOT NULL,
    task_id text NOT NULL,
    expected_revision bigint NOT NULL,
    state text DEFAULT 'PENDING'::text NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT jobs_check CHECK (((state = 'DONE'::text) = (completed_at IS NOT NULL))),
    CONSTRAINT jobs_expected_revision_check CHECK ((expected_revision >= 0)),
    CONSTRAINT jobs_state_check CHECK ((state = ANY (ARRAY['PENDING'::text, 'DONE'::text])))
);


--
-- Name: receipts; Type: TABLE; Schema: wa_pilot; Owner: -
--

CREATE TABLE wa_pilot.receipts (
    receipt_key text NOT NULL,
    fingerprint jsonb NOT NULL,
    CONSTRAINT receipts_receipt_key_check CHECK ((receipt_key ~ '^WA-[A-Za-z0-9_-]{1,100}$'::text))
);


--
-- Name: targets; Type: TABLE; Schema: wa_pilot; Owner: -
--

CREATE TABLE wa_pilot.targets (
    workflow_id text NOT NULL,
    task_id text NOT NULL,
    revision bigint NOT NULL,
    CONSTRAINT targets_revision_check CHECK ((revision >= 0)),
    CONSTRAINT targets_task_id_check CHECK ((task_id = ANY (ARRAY['WA-UP-03'::text, 'WA-UP-04'::text, 'WA-UP-05'::text, 'WA-UP-06'::text, 'WA-UP-07'::text, 'WA-UP-08'::text, 'WA-UP-09'::text, 'WA-PILOT-TEST-01'::text]))),
    CONSTRAINT targets_workflow_id_check CHECK ((workflow_id = 'WA-ECO-20261210-01'::text))
);


--
-- Name: effects effects_pkey; Type: CONSTRAINT; Schema: wa_pilot; Owner: -
--

ALTER TABLE ONLY wa_pilot.effects
    ADD CONSTRAINT effects_pkey PRIMARY KEY (receipt_key);


--
-- Name: jobs jobs_pkey; Type: CONSTRAINT; Schema: wa_pilot; Owner: -
--

ALTER TABLE ONLY wa_pilot.jobs
    ADD CONSTRAINT jobs_pkey PRIMARY KEY (receipt_key);


--
-- Name: receipts receipts_pkey; Type: CONSTRAINT; Schema: wa_pilot; Owner: -
--

ALTER TABLE ONLY wa_pilot.receipts
    ADD CONSTRAINT receipts_pkey PRIMARY KEY (receipt_key);


--
-- Name: targets targets_pkey; Type: CONSTRAINT; Schema: wa_pilot; Owner: -
--

ALTER TABLE ONLY wa_pilot.targets
    ADD CONSTRAINT targets_pkey PRIMARY KEY (workflow_id, task_id);


--
-- Name: one_pending_job_per_task; Type: INDEX; Schema: wa_pilot; Owner: -
--

CREATE UNIQUE INDEX one_pending_job_per_task ON wa_pilot.jobs USING btree (workflow_id, task_id) WHERE (state = 'PENDING'::text);


--
-- Name: effects effects_receipt_key_fkey; Type: FK CONSTRAINT; Schema: wa_pilot; Owner: -
--

ALTER TABLE ONLY wa_pilot.effects
    ADD CONSTRAINT effects_receipt_key_fkey FOREIGN KEY (receipt_key) REFERENCES wa_pilot.receipts(receipt_key);


--
-- Name: jobs jobs_receipt_key_fkey; Type: FK CONSTRAINT; Schema: wa_pilot; Owner: -
--

ALTER TABLE ONLY wa_pilot.jobs
    ADD CONSTRAINT jobs_receipt_key_fkey FOREIGN KEY (receipt_key) REFERENCES wa_pilot.receipts(receipt_key);


--
-- Name: jobs jobs_workflow_id_task_id_fkey; Type: FK CONSTRAINT; Schema: wa_pilot; Owner: -
--

ALTER TABLE ONLY wa_pilot.jobs
    ADD CONSTRAINT jobs_workflow_id_task_id_fkey FOREIGN KEY (workflow_id, task_id) REFERENCES wa_pilot.targets(workflow_id, task_id);


--
-- PostgreSQL database dump complete
--

