"""Public, standalone synthetic CI fixture. Never connect to production."""
import concurrent.futures as cf
import hashlib
import json
import os
import re
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
import uuid

import psycopg
import bcrypt
from psycopg import sql
from psycopg.types.json import Jsonb

ROOT = Path(__file__).resolve().parent
DB = 'atomic_ci'
ROLES = {r:'fixture_'+r for r in ('owner','submitter','worker')}
BASE = dict(workflowId='demo-workflow', revision='demo-v1', criterion='atomic-demo', status='PASS', proof='synthetic-proof', proofHash='a'*64)
IMAGE = 'ghcr.io/n8n-io/n8n@sha256:099941b764c43f6f3acd2683714fe32abb3a7eb3a2f3cb9ace1c7ad9bd0d668d'
EXPECTED = {'Atomic accept':'accepted','Atomic replay':'replay','Atomic conflict':'conflict','Apply effect':'applied','Repeat effect':'already_applied',
            'Target accept':'accepted','Target conflict':'target_conflict','Target apply':'applied',
            'Target stale':'stale_revision','Target replay':'replay','Target repeat':'already_applied'}
def require_scope():
    assert os.environ.get('GITHUB_ACTIONS')=='true' and os.environ.get('RUNNER_ENVIRONMENT')=='github-hosted'
    assert os.environ.get('FIXTURE_SCOPE')=='isolated-service-only' and os.environ.get('PGHOST')=='127.0.0.1' and os.environ.get('PGDATABASE')==DB and os.environ.get('PGPORT','').isdigit()
def check(name, value):
    if not value: raise AssertionError(name)
    print('PASS',name,flush=True)
def payload(key, **changes): return {**BASE,'receiptKey':key,**changes}
def connect(user,password,autocommit=True):
    return psycopg.connect(host='127.0.0.1',port=int(os.environ['PGPORT']),dbname=DB,user=user,password=password,connect_timeout=5,options='-c statement_timeout=15000 -c lock_timeout=10000',autocommit=autocommit)
def submit(c,p): return c.execute('SELECT fixture.submit(%s)',(Jsonb(p),)).fetchone()[0]
def apply(c,k): return c.execute('SELECT fixture.apply_one(%s)',(k,)).fetchone()[0]
def state(c,k):
    return c.execute('SELECT (SELECT count(*) FROM fixture.receipts WHERE receipt_key=%s),(SELECT count(*) FROM fixture.jobs WHERE receipt_key=%s),(SELECT count(*) FROM fixture.effects WHERE receipt_key=%s),(SELECT state FROM fixture.jobs WHERE receipt_key=%s)',(k,)*4).fetchone()
def target_revision(c,target):
    return c.execute('SELECT revision FROM fixture.targets WHERE target_id=%s',(target,)).fetchone()[0]
def race(admin,user,pw,op,x,y,expected):
    with connect(user,pw,False) as a, connect(user,pw) as b:
        first=op(a,x)
        with cf.ThreadPoolExecutor(max_workers=1) as pool:
            f=pool.submit(op,b,y)
            overlap=False
            try:
                deadline=time.monotonic()+6
                while time.monotonic()<deadline:
                    if a.info.backend_pid in admin.execute('SELECT pg_blocking_pids(%s)',(b.info.backend_pid,)).fetchone()[0]:
                        overlap=True
                        break
                    time.sleep(.05)
                a.commit()
                second=f.result(timeout=16)
            finally:
                a.rollback()
        return overlap and (first['decision'],second['decision'])==expected
def child(key,phase):
    require_scope()
    c=connect(ROLES['worker'],os.environ['FIXTURE_CHILD_PASSWORD'],False)
    if apply(c,key)['decision']!='applied': sys.exit(3)
    if phase=='after': c.commit()
    # Abrupt exit of this disposable CI client only.
    os._exit(91)
def extract(raw):
    # n8n execute logs the JSON result through its logger. Handle both plain
    # JSON and the documented JSON log envelope containing a message string.
    raw=re.sub(r'\x1b\[[0-?]*[ -/]*[@-~]','',raw)
    decoder=json.JSONDecoder()
    found=[]
    diagnostics=[]
    def inspect(obj,depth=0):
        if depth>4 or not isinstance(obj,dict): return
        data=obj.get('data',obj)
        if isinstance(data,dict) and isinstance(data.get('resultData'),dict):
            result=data['resultData']
            rd=result.get('runData',{})
            diagnostics.append({'status':obj.get('status'),'finished':obj.get('finished'),'has_error':bool(result.get('error')),'nodes':{name:len(rd[name]) for name in EXPECTED if name in rd}})
            if result.get('error') or obj.get('status') not in ('success',None) or obj.get('finished') is False: return
            try:
                out={}
                for name in EXPECTED:
                    value=rd[name][0]['data']['main'][0][0]['json']['receipt']
                    out[name]=json.loads(value)['decision'] if isinstance(value,str) else value['decision']
                found.append(out)
            except (ValueError,KeyError,IndexError,TypeError): pass
        for key in ('message','msg','data','result','execution'):
            nested=obj.get(key)
            if isinstance(nested,str):
                try: inspect(json.loads(nested),depth+1)
                except ValueError: pass
            elif isinstance(nested,dict): inspect(nested,depth+1)
    for match in re.finditer(r'\{',raw):
        try: obj,_=decoder.raw_decode(raw,match.start())
        except ValueError: continue
        inspect(obj)
        if found: break
    if not found:
        print('native output shape:',json.dumps(diagnostics[-5:]),'bytes:',len(raw.encode()),flush=True)
        raise AssertionError('Native n8n receipt output missing')
    return found[0]
def native(passwords,admin):
    network=os.environ['SERVICE_NETWORK']
    assert network.startswith('github_network_')
    with tempfile.TemporaryDirectory(prefix='atomic-fixture-') as directory:
        p=Path(directory)
        ids={'submitter':'FixtureSubmit01','worker':'FixtureWorker01'}
        creds=[dict(id=ids[r],name='Fixture '+r,type='postgres',usageScope='project',data=dict(host='postgres',port=5432,database=DB,user=ROLES[r],password=passwords[r],ssl='disable',sshTunnel=False)) for r in ids]
        key='demo-native'
        specs=[('Atomic accept','submitter','SELECT fixture.submit($1::jsonb) AS receipt;',json.dumps(payload(key))),('Atomic replay','submitter','SELECT fixture.submit($1::jsonb) AS receipt;',json.dumps(payload(key))),('Atomic conflict','submitter','SELECT fixture.submit($1::jsonb) AS receipt;',json.dumps(payload(key,proof='changed'))),('Apply effect','worker','SELECT fixture.apply_one($1::text) AS receipt;',key),('Repeat effect','worker','SELECT fixture.apply_one($1::text) AS receipt;',key)]
        target_key='demo-native-target'
        target='demo-target-native'
        target_payload=payload(target_key,target=target,expectedRevision=0)
        specs.extend([
            ('Target accept','submitter','SELECT fixture.submit($1::jsonb) AS receipt;',json.dumps(target_payload)),
            ('Target conflict','submitter','SELECT fixture.submit($1::jsonb) AS receipt;',json.dumps(payload('demo-native-conflict',target=target,expectedRevision=0))),
            ('Target apply','worker','SELECT fixture.apply_one($1::text) AS receipt;',target_key),
            ('Target stale','submitter','SELECT fixture.submit($1::jsonb) AS receipt;',json.dumps(payload('demo-native-stale',target=target,expectedRevision=0))),
            ('Target replay','submitter','SELECT fixture.submit($1::jsonb) AS receipt;',json.dumps(target_payload)),
            ('Target repeat','worker','SELECT fixture.apply_one($1::text) AS receipt;',target_key),
        ])
        nodes=[dict(id=str(uuid.uuid4()),name='Manual test',type='n8n-nodes-base.manualTrigger',typeVersion=1,position=[0,0],parameters={})]
        for i,(name,role,query,arg) in enumerate(specs,1):
            nodes.append(dict(id=str(uuid.uuid4()),name=name,type='n8n-nodes-base.postgres',typeVersion=2.9,position=[i*220,0],parameters=dict(resource='database',operation='executeQuery',query=query,options=dict(queryBatching='single',connectionTimeout=10,queryReplacement='={{ '+json.dumps([arg])+' }}')),credentials={'postgres':{'id':ids[role],'name':'Fixture '+role}}))
        wf=dict(id='NativeFixture001',name='Synthetic native acceptance',active=False,nodes=nodes,connections={a['name']:{'main':[[dict(node=b['name'],type='main',index=0)]]} for a,b in zip(nodes,nodes[1:])},settings={'executionOrder':'v1'})
        for name,value in [('credentials.json',creds),('workflow.json',wf)]:
            dest=p/name;dest.write_text(json.dumps(value));dest.chmod(0o600)
        owner_hash=bcrypt.hashpw(secrets.token_bytes(32).hex().encode(),bcrypt.gensalt(rounds=12)).decode()
        owner_env={'N8N_INSTANCE_OWNER_MANAGED_BY_ENV':'true','N8N_INSTANCE_OWNER_EMAIL':'fixture-owner@example.invalid','N8N_INSTANCE_OWNER_FIRST_NAME':'Fixture','N8N_INSTANCE_OWNER_LAST_NAME':'Owner','N8N_INSTANCE_OWNER_PASSWORD_HASH':owner_hash,'N8N_LISTEN_ADDRESS':'127.0.0.1','N8N_PORT':'5678','N8N_LOG_LEVEL':'debug'}
        bootstrap="set -eu\necho STAGE:bootstrap\nn8n start >/tmp/bootstrap.log 2>&1 &\nserver=$!\ntrap 'kill \"$server\" 2>/dev/null || true; wait \"$server\" 2>/dev/null || true' EXIT\ni=0\nuntil node -e 'fetch(\"http://127.0.0.1:5678/healthz/readiness\").then(r=>{if(!r.ok)process.exit(1)}).catch(()=>process.exit(1))' >/dev/null 2>&1; do\n  if ! kill -0 \"$server\" 2>/dev/null || [ \"$i\" -ge 90 ]; then cat /tmp/bootstrap.log >&2; exit 20; fi\n  i=$((i+1)); sleep 1\ndone\nkill \"$server\"\nwait \"$server\" || true\ntrap - EXIT\necho STAGE:credentials\nn8n import:credentials --input=/fixture/credentials.json >/tmp/import-credentials.log 2>&1 || { cat /tmp/import-credentials.log >&2; exit 21; }\ngrep -q 'Successfully imported 2 credentials' /tmp/import-credentials.log || { cat /tmp/import-credentials.log >&2; exit 24; }\necho STAGE:workflow\nn8n import:workflow --input=/fixture/workflow.json >/tmp/import-workflow.log 2>&1 || { cat /tmp/import-workflow.log >&2; exit 22; }\necho STAGE:execute\nN8N_LOG_FORMAT=json N8N_LOG_LEVEL=info n8n execute --id=NativeFixture001 --rawOutput"
        cmd=['docker','run','--rm','--network',network,'--user',f'{os.getuid()}:{os.getgid()}','--cap-drop=ALL','--security-opt=no-new-privileges','--tmpfs','/tmp:rw,nosuid,nodev,mode=1777','--mount',f'type=bind,src={p},dst=/fixture,readonly','-e','HOME=/tmp','-e','N8N_USER_FOLDER=/tmp','-e','N8N_DIAGNOSTICS_ENABLED=false','-e','N8N_VERSION_NOTIFICATIONS_ENABLED=false','-e','N8N_PERSONALIZATION_ENABLED=false','-e','N8N_TEMPLATES_ENABLED=false']
        for k,v in owner_env.items(): cmd.extend(['-e',k+'='+v])
        cmd.extend(['--entrypoint','/bin/sh',IMAGE,'-c',bootstrap])
        r=subprocess.run(cmd,capture_output=True,text=True,timeout=300)
        print('native CLI exit:',r.returncode,'stdout SHA256:',hashlib.sha256(r.stdout.encode()).hexdigest(),flush=True)
        # Never emit credential-bearing raw output; diagnostics are restricted flags.
        if r.returncode!=0:
            output=(r.stdout+r.stderr).lower()
            print('native error flags:',{s:s in output for s in ['permission denied','credential','not found','econnrefused','authentication failed','unknown option','error','failed to find owner','no such file','enoent','eacces','sqlite','migration','personal project','invalid','settings','encryption','cannot find','could not find','constraint','unsupported','not supported','user-management:reset']},flush=True)
        if r.returncode!=0:
            # Emit only structural error signatures; no raw credential or environment output.
            signatures=re.findall(r'(?:NOT NULL|CHECK|UNIQUE|FOREIGN KEY) constraint failed(?:: [A-Za-z0-9_.-]+)?|SQLITE_[A-Z_]+|(?:Migration|migration) [A-Za-z0-9_]+ failed|Failed to find owner|Unknown flag: [A-Za-z0-9_-]+|invalid input syntax for type [A-Za-z0-9_]+',r.stdout+'\n'+r.stderr,re.IGNORECASE)
            print('native structural errors:',sorted(set(signatures)),flush=True)
            # The only input credentials are random, disposable fixture values.
            # Report bounded error lines after removing those values and opaque strings.
            diagnostic=r.stdout+'\n'+r.stderr
            for secret in [*passwords.values(),owner_hash]: diagnostic=diagnostic.replace(secret,'[redacted]')
            diagnostic=re.sub(r'[A-Za-z0-9+/=_-]{32,}','[opaque]',diagnostic)
            lines=[line for line in diagnostic.splitlines() if re.search(r'error|failed|constraint|invalid|exception',line,re.I)]
            print('native diagnostic:',json.dumps([line[:400] for line in lines[-12:]]),flush=True)
        print('native stages:',[line for line in r.stdout.splitlines() if line in ('STAGE:bootstrap','STAGE:credentials','STAGE:workflow','STAGE:execute')],flush=True)
        check('native CLI exit',r.returncode==0)
        native_state=state(admin,'demo-native')
        print('native database state:',native_state,flush=True)
        check('native stored effect exactly once',native_state==(1,1,1,'DONE'))
        actual=extract(r.stdout+'\n'+r.stderr)
        check('native exact receipts',actual==EXPECTED)
        check('native scoped revision and one effect',
              target_revision(admin,'demo-target-native')==1 and
              state(admin,'demo-native-target')==(1,1,1,'DONE') and
              state(admin,'demo-native-conflict')==(0,0,0,None) and
              state(admin,'demo-native-stale')==(0,0,0,None))
        print('native decisions:',json.dumps(actual,sort_keys=True),flush=True)
def scoped_target_acceptance(admin,passwords,s,w):
    a,b='demo-target-a','demo-target-b'
    for name,changes,decision in [
        ('unknown',{'target':'unknown','expectedRevision':0},'invalid_target'),
        ('missing-target',{'expectedRevision':0},'invalid_target'),
        ('missing-revision',{'target':a},'invalid_target_revision'),
        ('negative',{'target':a,'expectedRevision':-1},'invalid_target_revision'),
        ('fraction',{'target':a,'expectedRevision':0.5},'invalid_target_revision'),
        ('string',{'target':a,'expectedRevision':'0'},'invalid_target_revision'),
    ]:
        k='demo-target-invalid-'+name
        check('scoped input '+name,submit(s,payload(k,**changes))['decision']==decision
              and state(admin,k)==(0,0,0,None))
    for conn,query in [(s,'SELECT * FROM fixture.targets'),(w,'SELECT * FROM fixture.targets'),
                       (s,'UPDATE fixture.targets SET revision=0 WHERE false'),
                       (w,'UPDATE fixture.targets SET revision=0 WHERE false')]:
        try:
            conn.execute(query)
        except psycopg.errors.InsufficientPrivilege:
            pass
        else:
            raise AssertionError('target role boundary not enforced')
    check('scoped target role boundaries',True)
    key='demo-target-first'
    conflict='demo-target-conflict'
    first=payload(key,target=a,expectedRevision=0)
    check('different receipt keys compete for one target',
          race(admin,ROLES['submitter'],passwords['submitter'],submit,first,
               payload(conflict,target=a,expectedRevision=0),('accepted','target_conflict')))
    check('losing claim has no receipt or effect',
          state(admin,key)==(1,1,0,'PENDING') and state(admin,conflict)==(0,0,0,None)
          and target_revision(admin,a)==0)
    before_key='demo-target-b-before'
    check('different target remains eligible while first target pending',
          submit(s,payload(before_key,target=b,expectedRevision=0))['decision']=='accepted'
          and target_revision(admin,b)==0)
    check('target revision advances atomically with effect',
          apply(w,key)['decision']=='applied' and target_revision(admin,a)==1
          and state(admin,key)==(1,1,1,'DONE') and target_revision(admin,b)==0)
    stale='demo-target-stale'
    check('stale dynamic revision rejected with no side effects',
          submit(s,payload(stale,target=a,expectedRevision=0))['decision']=='stale_revision'
          and state(admin,stale)==(0,0,0,None))
    check('exact old receipt reconciles without repeated effect',
          submit(s,first)['decision']=='replay' and apply(w,key)['decision']=='already_applied'
          and target_revision(admin,a)==1 and state(admin,key)==(1,1,1,'DONE'))
    check('receipt cannot be rebound to another target or revision',
          submit(s,payload(key,target=b,expectedRevision=0))['decision']=='conflict'
          and submit(s,payload(key,target=a,expectedRevision=1))['decision']=='conflict'
          and target_revision(admin,a)==1 and target_revision(admin,b)==0)
    after_key='demo-target-a-after'
    check('next revision eligible',submit(s,payload(after_key,target=a,expectedRevision=1))['decision']=='accepted')
    for phase,k,target,revision in [('before',before_key,b,0),('after',after_key,a,1)]:
        result=subprocess.run([sys.executable,__file__,'--child',k,phase],
                              env=dict(os.environ,FIXTURE_CHILD_PASSWORD=passwords['worker']),
                              capture_output=True,timeout=20)
        check('scoped abrupt client exit '+phase,result.returncode==91)
        expected=(1,1,0,'PENDING') if phase=='before' else (1,1,1,'DONE')
        revision_at_crash=revision if phase=='before' else revision+1
        deadline=time.monotonic()+5
        while (state(admin,k)!=expected or target_revision(admin,target)!=revision_at_crash) and time.monotonic()<deadline:
            time.sleep(.05)
        check('scoped state and revision after interruption '+phase,
              state(admin,k)==expected and target_revision(admin,target)==revision_at_crash)
        check('scoped bounded recovery '+phase,
              apply(w,k)['decision']==('applied' if phase=='before' else 'already_applied')
              and state(admin,k)==(1,1,1,'DONE') and target_revision(admin,target)==revision+1)
def main():
    require_scope()
    passwords={r:secrets.token_hex(24) for r in ROLES}
    with connect('postgres',os.environ['PGPASSWORD']) as admin:
        check('fresh PostgreSQL 17 fixture',admin.execute("SELECT current_database()=%s AND current_setting('server_version_num')::int BETWEEN 170000 AND 179999 AND NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname='fixture') AND NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname LIKE 'fixture_%%')",(DB,)).fetchone()[0])
        for role,name in ROLES.items():
            admin.execute(sql.SQL('CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT PASSWORD {}').format(sql.Identifier(name),sql.Literal(passwords[role])))
        admin.execute('GRANT CREATE ON DATABASE atomic_ci TO fixture_owner')
        with connect(ROLES['owner'],passwords['owner']) as owner: owner.execute((ROOT/'schema.sql').read_text(),prepare=False)
        with connect(ROLES['submitter'],passwords['submitter']) as s,connect(ROLES['worker'],passwords['worker']) as w:
            key='demo-valid'
            check('accept replay conflict',[submit(s,payload(key))['decision'],submit(s,payload(key))['decision'],submit(s,payload(key,proof='changed'))['decision']]==['accepted','replay','conflict'])
            check('receipt and job atomic',state(admin,key)==(1,1,0,'PENDING'))
            for exp,change in [('wrong_workflow',{'workflowId':'bad'}),('stale_revision',{'revision':'bad'}),('deferred',{'criterion':'deferred-demo'}),('unknown_criterion',{'criterion':'bad'}),('invalid_status',{'status':'bad'}),('missing_proof',{'proof':''}),('wrong_hash',{'proofHash':'bad'})]:
                k='demo-invalid-'+exp
                check(exp,submit(s,payload(k,**change))['decision']==exp and state(admin,k)==(0,0,0,None))
            check('invalid_id',submit(s,payload(''))['decision']=='invalid_id')
            for conn,query in [(s,"SELECT fixture.apply_one('demo-valid')"),(w,"SELECT fixture.submit('{}'::jsonb)"),(s,'SELECT * FROM fixture.receipts'),(w,'SELECT * FROM fixture.jobs')]:
                try: conn.execute(query)
                except psycopg.errors.InsufficientPrivilege: pass
                else: raise AssertionError('role boundary not enforced')
            check('four negative role checks',True)
            check('first effect once',apply(w,key)['decision']=='applied' and apply(w,key)['decision']=='already_applied' and state(admin,key)==(1,1,1,'DONE'))
            for suffix,proof,expected in [('duplicate','synthetic-proof','replay'),('conflict','changed','conflict')]:
                k='demo-overlap-'+suffix
                check('actual transaction overlap '+suffix,race(admin,ROLES['submitter'],passwords['submitter'],submit,payload(k),payload(k,proof=proof),('accepted',expected)))
                check('one persisted receipt '+suffix,state(admin,k)==(1,1,0,'PENDING'))
                check('one effect '+suffix,apply(w,k)['decision']=='applied' and state(admin,k)==(1,1,1,'DONE'))
            k='demo-worker-overlap';submit(s,payload(k))
            check('actual worker lock overlap',race(admin,ROLES['worker'],passwords['worker'],apply,k,k,('applied','already_applied')) and state(admin,k)==(1,1,1,'DONE'))
            k='demo-submit-rollback'
            with connect(ROLES['submitter'],passwords['submitter'],False) as abandoned:
                submit(abandoned,payload(k));abandoned.rollback()
            check('receipt and job rollback',state(admin,k)==(0,0,0,None) and submit(s,payload(k))['decision']=='accepted' and apply(w,k)['decision']=='applied')
            for phase in ('before','after'):
                k='demo-crash-'+phase;submit(s,payload(k))
                result=subprocess.run([sys.executable,__file__,'--child',k,phase],env=dict(os.environ,FIXTURE_CHILD_PASSWORD=passwords['worker']),capture_output=True,timeout=20)
                check('abrupt client exit '+phase,result.returncode==91)
                expected=(1,1,0,'PENDING') if phase=='before' else (1,1,1,'DONE')
                deadline=time.monotonic()+5
                while state(admin,k)!=expected and time.monotonic()<deadline: time.sleep(.05)
                check('state after interruption '+phase,state(admin,k)==expected)
                check('automatic bounded retry '+phase,apply(w,k)['decision']==('applied' if phase=='before' else 'already_applied') and state(admin,k)==(1,1,1,'DONE'))
            scoped_target_acceptance(admin,passwords,s,w)
            native(passwords,admin)
            counts=admin.execute("SELECT (SELECT count(*) FROM fixture.receipts),(SELECT count(*) FROM fixture.jobs),(SELECT count(*) FROM fixture.effects),(SELECT count(*) FROM fixture.jobs WHERE state<>'DONE')").fetchone()
            check('final ledger invariants',counts==(12,12,12,0))
            check('final target revisions',
                  admin.execute('SELECT target_id,revision FROM fixture.targets ORDER BY target_id').fetchall()
                  ==[('demo-target-a',2),('demo-target-b',1),('demo-target-native',1)])
            print('ALL CHECKS PASSED',counts,flush=True)
if __name__=='__main__':
    try:
        if len(sys.argv)==4 and sys.argv[1]=='--child': child(sys.argv[2],sys.argv[3])
        elif len(sys.argv)==1: main()
        else: sys.exit(2)
    except Exception as exc:
        print('FAILED:',type(exc).__name__,str(exc) if isinstance(exc,AssertionError) else '',flush=True)
        sys.exit(1)
