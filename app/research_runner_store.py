"""Durable runner checkpoints, leases and budgets in the existing SQLite backend."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import time
import unicodedata
from contextlib import closing, contextmanager
from uuid import uuid4

from app import storage

TERMINAL = {"completed", "exhausted", "limit_reached", "cancelled", "blocked"}
DEFAULT_LIMITS = {"searches": 50, "reads": 1000, "attempts": 1500,
    "analysis": 1500, "seconds": None, "concurrency": 3}
UPPER_LIMITS = {"searches": 2000, "reads": 20000, "attempts": 40000,
                "analysis": 20000, "seconds": 604800, "concurrency": 4}


@contextmanager
def connect():
    with closing(sqlite3.connect(storage.DB_PATH, timeout=30)) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            yield conn


def init():
    storage.init_db()
    with connect() as conn:
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS research_runners (
          research_id TEXT PRIMARY KEY REFERENCES researches(id),
          status TEXT NOT NULL, target INTEGER NOT NULL, limits_json TEXT NOT NULL,
          used_json TEXT NOT NULL DEFAULT '{}', plan_json TEXT,
          owner TEXT, lease_until REAL NOT NULL DEFAULT 0,
          deadline REAL NOT NULL, reason TEXT, target_channel TEXT,
          artifact_id TEXT, notified INTEGER NOT NULL DEFAULT 0,
          last_progress INTEGER NOT NULL DEFAULT 0, failures INTEGER NOT NULL DEFAULT 0,
          next_at REAL NOT NULL DEFAULT 0, generation INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS runner_work (
          id TEXT PRIMARY KEY, research_id TEXT NOT NULL REFERENCES research_runners(research_id),
          kind TEXT NOT NULL, key TEXT NOT NULL, payload TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
          next_at REAL NOT NULL DEFAULT 0, result_json TEXT, error TEXT,
          UNIQUE(research_id,kind,key)
        );
        CREATE TABLE IF NOT EXISTS runner_operations (
          research_id TEXT NOT NULL REFERENCES researches(id), operation_id TEXT NOT NULL,
          fingerprint TEXT NOT NULL, response TEXT NOT NULL,
          PRIMARY KEY(research_id, operation_id)
        );
        CREATE TABLE IF NOT EXISTS runner_domains (
          research_id TEXT NOT NULL REFERENCES research_runners(research_id),
          domain TEXT NOT NULL, next_at REAL NOT NULL DEFAULT 0,
          PRIMARY KEY(research_id,domain)
        );
        CREATE TABLE IF NOT EXISTS runner_health (
          research_id TEXT PRIMARY KEY REFERENCES research_runners(research_id),
          consecutive_failures INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS runner_candidates (
          research_id TEXT NOT NULL REFERENCES research_runners(research_id),
          candidate_key TEXT NOT NULL, payload TEXT NOT NULL, reason TEXT NOT NULL,
          PRIMARY KEY(research_id,candidate_key)
        );
        CREATE TABLE IF NOT EXISTS runner_record_categories (
          research_id TEXT NOT NULL REFERENCES research_runners(research_id),
          record_id TEXT NOT NULL REFERENCES extracted_records(id),
          category_id TEXT NOT NULL,
          PRIMARY KEY(research_id,record_id)
        );
        CREATE INDEX IF NOT EXISTS idx_runner_work_pending
          ON runner_work(research_id,status,kind,next_at);
        CREATE TABLE IF NOT EXISTS runner_model_turns (
          research_id TEXT NOT NULL REFERENCES research_runners(research_id),
          turn_key TEXT NOT NULL, payload_json TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
          call_id TEXT UNIQUE, response_json TEXT, received_at TEXT, error TEXT,
          PRIMARY KEY(research_id,turn_key)
        );
        CREATE TABLE IF NOT EXISTS runner_model_responses (
          call_id TEXT PRIMARY KEY, payload_hash TEXT NOT NULL,
          status TEXT NOT NULL, started_at REAL NOT NULL,
          response_json TEXT, received_at TEXT
        );
        """)
        from app.record_enrichment import init as init_enrichment
        init_enrichment(conn)
        from app.research_planner import init as init_planner
        init_planner(conn)


def event(conn, rid, kind, payload):
    conn.execute("INSERT INTO events(research_id,event_type,payload) VALUES(?,?,?)",
                 (rid, kind, json.dumps(payload, ensure_ascii=False)))


def set_status(conn, rid, status, reason=None):
    conn.execute("UPDATE research_runners SET status=?,reason=? WHERE research_id=?",
                 (status, reason, rid))
    conn.execute("UPDATE researches SET status=? WHERE id=?", (status, rid))
    payload = {"status": status, "reason": reason}
    if status=='paused':payload['paused_at']=time.time()
    event(conn, rid, "runner_state", payload)


def start(task, target, limits=None, target_channel=None, research_id=None, *, planner_version=0):
    # Admission-time choice, never inferred from model output or Worker config.
    if type(planner_version) is not int or planner_version not in (0, 1):
        raise ValueError("planner_version must be 0 (legacy) or 1 (opt-in)")
    init()
    if not isinstance(task, str) or not 2 <= len(task.strip()) <= 10000:
        raise ValueError("task must contain 2–10000 characters")
    if type(target) is not int or not 1 <= target <= 10000:
        raise ValueError("target must be 1–10000")
    from app.runner_contract import counted_categories
    requested_target = target
    categories = counted_categories(task)
    if categories:
        target = sum(c['target'] for c in categories)
    config = {**DEFAULT_LIMITS, **(limits or {})}
    if set(config) != set(DEFAULT_LIMITS):
        raise ValueError("Unknown budget")
    for key, value in config.items():
        if not (key == 'seconds' and value is None) and (type(value) is not int or not 1 <= value <= UPPER_LIMITS[key]):
            raise ValueError(f"Invalid limit: {key}")
    rid = research_id or str(uuid4())
    with connect() as conn:
        if research_id:
            if not conn.execute("SELECT 1 FROM researches WHERE id=?", (rid,)).fetchone():
                raise ValueError("Research not found")
            if conn.execute("SELECT 1 FROM research_runners WHERE research_id=?", (rid,)).fetchone():
                raise ValueError("Runner already exists; use resume or reopen")
        else:
            conn.execute("INSERT INTO researches(id,task,status) VALUES(?,?,'running')", (rid, task))
        conn.execute("""INSERT INTO research_runners
          (research_id,status,target,limits_json,deadline,target_channel,plan_json)
          VALUES(?,'running',?,?,?,?,?)""",
          (rid, target, json.dumps(config), time.time()+config["seconds"] if config['seconds'] is not None else 0, target_channel,
           json.dumps({'categories': categories, 'planner_version': planner_version}, ensure_ascii=False)))
        set_status(conn, rid, "running", "started")
        if requested_target != target:
            event(conn,rid,'runner_target_normalized',{'requested_target':requested_target,'target':target,'categories':categories})
    return state(rid)


def state(rid):
    with connect() as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='research_runners'").fetchone():
            raise ValueError("Runner not found")
        row = conn.execute("SELECT * FROM research_runners WHERE research_id=?", (rid,)).fetchone()
        if row is None:
            raise ValueError("Runner not found")
        result = dict(row)
        result.pop("owner")
        for key in ("limits_json", "used_json", "plan_json"):
            result[key.removesuffix("_json")] = json.loads(result.pop(key) or "null")
        from app.runner_identity import unique_verified_records
        from app.object_quality import evaluate_object
        qualities={row['id']:evaluate_object(conn,row['id']) for row in conn.execute('SELECT id FROM extracted_records WHERE research_id=?',(rid,))}
        result['object_quality']=list(qualities.values())
        result['stored_verified_records']=sum(q['stored_review_status']=='verified' for q in qualities.values())
        result['verified_records']=sum(q['target_eligible'] for q in qualities.values())
        records = unique_verified_records(conn, rid, qualities=qualities)
        result['verification_recheck_required']=sum(q['stored_review_status']=='verified' and not q['target_eligible'] for q in qualities.values())
        result["verified"] = len(records)
        result["unique_verified"] = result["verified"]
        categories = (result['plan'] or {}).get('categories', [])
        assignments = {r['record_id']:r['category_id'] for r in conn.execute(
            'SELECT record_id,category_id FROM runner_record_categories WHERE research_id=?', (rid,))}
        result['categories'] = [{**c, 'confirmed': sum(assignments.get(r['id'])==c['id'] for r in records)} for c in categories]
        result['quota_confirmed'] = sum(min(c['target'],c['confirmed']) for c in result['categories']) if categories else result['verified']
        if categories:result['verified']=result['quota_confirmed']
        from app.runner_contract import type_coverage
        result['type_coverage'] = [] if categories else type_coverage(result['plan'], records)
        result["work"] = [dict(x) for x in conn.execute("SELECT kind,status,count(*) count FROM runner_work WHERE research_id=? GROUP BY kind,status", (rid,))]
        result["candidates"] = [dict(x) for x in conn.execute("SELECT reason,count(*) count FROM runner_candidates WHERE research_id=? GROUP BY reason",(rid,))]
        if (result['plan'] or {}).get('planner_version'):
            result['planning']={'version':result['plan']['planner_version'],
                'decisions':[dict(x) for x in conn.execute('SELECT reason,count(*) work_items,sum(count) observations FROM runner_planner_decisions WHERE research_id=? GROUP BY reason',(rid,))]}
        return result


def control(rid, action, limits=None):
    with connect() as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='research_runners'").fetchone():
            raise ValueError("Runner not found")
        row = conn.execute("SELECT * FROM research_runners WHERE research_id=?", (rid,)).fetchone()
        if row is None:
            raise ValueError("Runner not found")
        status = row["status"]
        if limits:
            if action not in {"resume", "reopen"} or status == "running":
                raise ValueError("Budgets may change only on explicit resume/reopen")
            config = {**json.loads(row["limits_json"]), **limits}
            if set(config) != set(DEFAULT_LIMITS) or any(not (k=='seconds' and v is None) and (type(v) is not int or not 1 <= v <= UPPER_LIMITS[k]) for k,v in config.items()):
                raise ValueError("Invalid limits")
            if any(config[k] < v for k,v in json.loads(row["used_json"]).items()):
                raise ValueError("Limits cannot be below already reserved usage")
            conn.execute("UPDATE research_runners SET limits_json=? WHERE research_id=?", (json.dumps(config), rid))
            if config['searches'] > json.loads(row['limits_json'])['searches']:
                restored=conn.execute("UPDATE runner_work SET status='pending',error=NULL,next_at=0 WHERE research_id=? AND kind='search' AND status='skipped_budget' AND error='searches'",(rid,)).rowcount
                if restored:event(conn,rid,'runner_search_work_restored',{'count':restored})
            if "seconds" in limits:
                conn.execute("UPDATE research_runners SET deadline=? WHERE research_id=?", (time.time()+config['seconds'] if config['seconds'] is not None else 0, rid))
            event(conn, rid, "runner_budget_changed", {"limits": config})
        if action == "pause" and status == "running":
            set_status(conn, rid, "paused", "user_pause")
        elif action == "cancel" and status not in {"completed", "cancelled"}:
            set_status(conn, rid, "cancelled", "user_cancel")
        elif action == "resume" and (status == "paused" or (status == "limit_reached" and limits)):
            if status=='paused' and row['deadline'] > 0 and not (limits and 'seconds' in limits):
                pause=conn.execute("SELECT payload,strftime('%s',created_at) AS stamp FROM events WHERE research_id=? AND event_type='runner_state' AND json_extract(payload,'$.status')='paused' ORDER BY id DESC LIMIT 1",(rid,)).fetchone()
                if pause:
                    paused_at=json.loads(pause['payload']).get('paused_at',float(pause['stamp']))
                    conn.execute('UPDATE research_runners SET deadline=? WHERE research_id=?',(time.time()+max(0,row['deadline']-paused_at),rid))
            set_status(conn, rid, "running", "user_resume")
            conn.execute("UPDATE research_runners SET notified=0,failures=0,next_at=0,artifact_id=NULL WHERE research_id=?", (rid,))
            conn.execute('UPDATE runner_health SET consecutive_failures=0 WHERE research_id=?',(rid,))
        elif action == "reopen" and status in TERMINAL:
            limits = json.loads(conn.execute('SELECT limits_json FROM research_runners WHERE research_id=?',(rid,)).fetchone()[0])
            conn.execute("UPDATE research_runners SET deadline=?,generation=generation+1,failures=0,next_at=0,notified=0,artifact_id=NULL WHERE research_id=?", (time.time()+limits['seconds'] if limits.get('seconds') is not None else 0, rid))
            # Budgets and successful checkpoints are retained; raising budgets is a separate decision.
            set_status(conn, rid, "running", "explicit_reopen")
            conn.execute('UPDATE runner_health SET consecutive_failures=0 WHERE research_id=?',(rid,))
        elif action == "retry-delivery" and status in TERMINAL:
            conn.execute("UPDATE research_runners SET notified=0,failures=0,next_at=0 WHERE research_id=?",(rid,))
            event(conn,rid,"runner_delivery_retry",{})
        elif action not in {"pause", "cancel", "resume", "reopen", "retry-delivery"}:
            raise ValueError("Unknown action")
        elif not ((action == "pause" and status == "paused") or
                  (action == "cancel" and status == "cancelled") or
                  (action == "resume" and status == "running")):
            raise ValueError(f"Cannot {action} runner in {status}")
    return state(rid)


def revise_paused_plan(rid, required_fields, optional_fields):
    """Explicit plan revision only. No reprocessing, model calls or resume."""
    from app.runner_contract import counted_categories, query_category
    from app.fact_verification import _field_path_tokens
    for path in [*required_fields, *optional_fields]:_field_path_tokens(path)
    if not required_fields or set(required_fields) & set(optional_fields):
        raise ValueError('Required and optional fields must be nonempty/disjoint')
    with connect() as conn:
        row = conn.execute('SELECT * FROM research_runners WHERE research_id=?', (rid,)).fetchone()
        if row is None or row['status'] != 'paused' or row['lease_until'] > time.time():
            raise ValueError('Only a paused Runner without an active lease can be revised')
        task = conn.execute('SELECT task FROM researches WHERE id=?', (rid,)).fetchone()[0]
        categories = counted_categories(task)
        old = json.loads(row['plan_json'] or '{}')
        plan = {**old, 'contract_version':2, 'required_fields':required_fields,
                'optional_fields':optional_fields, 'categories':categories,
                'revision':old.get('revision',0)+1}
        target = sum(c['target'] for c in categories) if categories else row['target']
        conn.execute('UPDATE research_runners SET plan_json=?,target=? WHERE research_id=?', (json.dumps(plan,ensure_ascii=False),target,rid))
        for work in conn.execute("SELECT id,payload,kind FROM runner_work WHERE research_id=? AND status='pending'", (rid,)).fetchall():
            payload = json.loads(work['payload'])
            category = query_category(payload.get('query',payload.get('title','')), categories)
            if category:
                payload['category_id'] = category
                conn.execute('UPDATE runner_work SET payload=? WHERE id=?', (json.dumps(payload,ensure_ascii=False),work['id']))
        for c in categories:
            if not conn.execute("SELECT 1 FROM runner_work WHERE research_id=? AND kind='search' AND json_extract(payload,'$.category_id')=?", (rid,c['id'])).fetchone():
                add_work(conn,rid,'search',c['label'],{'query':c['label'],'category_id':c['id']})
        event(conn,rid,'runner_plan_revised',{'previous_plan':old,'plan':plan,'previous_target':row['target'],'target':target,'status':'paused'})
    return state(rid)


def claim(rid, ttl=420):
    token = uuid4().hex
    with connect() as conn:
        changed = conn.execute("""UPDATE research_runners SET owner=?,lease_until=?
          WHERE research_id=? AND lease_until<? AND next_at<=?
          AND (status='running' OR (status IN ('completed','exhausted','limit_reached','cancelled','blocked') AND notified=0))""",
          (token, time.time()+ttl, rid, time.time(), time.time())).rowcount
        if not changed:
            return None
        # Only the expired lease can be recovered. Successful work is never reset.
        conn.execute("UPDATE runner_work SET status=CASE WHEN attempts>=3 THEN 'failed' ELSE 'pending' END WHERE research_id=? AND status='running'", (rid,))
    return token


def fence(conn, rid, token):
    row = conn.execute("SELECT * FROM research_runners WHERE research_id=? AND owner=? AND lease_until>?", (rid, token, time.time())).fetchone()
    if row is None:
        raise RuntimeError("Runner lease lost")
    return row


def reserve(conn, rid, token, **amounts):
    row = fence(conn, rid, token)
    if row["status"] != "running":
        return False
    used, limits = json.loads(row["used_json"]), json.loads(row["limits_json"])
    reason = "seconds" if row['deadline'] > 0 and time.time() >= row["deadline"] else next(
        (key for key, amount in amounts.items() if used.get(key, 0)+amount > limits[key]), None)
    if reason:
        if reason == 'searches':
            skip_budget_searches(conn, rid, force=True)
            return False
        set_status(conn, rid, "limit_reached", reason)
        return False
    for key, amount in amounts.items():
        used[key] = used.get(key, 0)+amount
    conn.execute("UPDATE research_runners SET used_json=? WHERE research_id=?", (json.dumps(used), rid))
    return True


def add_work(conn, rid, kind, key, payload):
    from app.research_planner import admission
    admitted = admission(conn, rid, kind, key, payload)
    if admitted is None:
        return 0
    key, payload = admitted
    clean = " ".join(unicodedata.normalize("NFKC", key).casefold().split()) if kind == "search" else key
    added = conn.execute("INSERT OR IGNORE INTO runner_work(id,research_id,kind,key,payload) VALUES(?,?,?,?,?)",
                        (uuid4().hex, rid, kind, clean, json.dumps({**payload, "queued_at": time.time()}, ensure_ascii=False))).rowcount
    if kind == 'search': skip_budget_searches(conn, rid)
    return added


def skip_budget_searches(conn, rid, *, force=False):
    row = conn.execute('SELECT used_json,limits_json FROM research_runners WHERE research_id=?',(rid,)).fetchone()
    if row is None: return 0
    if not force and json.loads(row['used_json']).get('searches',0) < json.loads(row['limits_json'])['searches']:
        return 0
    skipped = conn.execute("UPDATE runner_work SET status='skipped_budget',error='searches' WHERE research_id=? AND kind='search' AND status='pending'", (rid,)).rowcount
    if skipped: event(conn,rid,'runner_search_budget_exhausted',{'skipped':skipped,'queue_processing_continues':True})
    return skipped


def source_progress(conn, rid, *, success):
    """Durable error streak; elapsed wall time is not a stagnation signal."""
    conn.execute('INSERT OR IGNORE INTO runner_health(research_id) VALUES(?)',(rid,))
    conn.execute('UPDATE runner_health SET consecutive_failures=CASE WHEN ? THEN 0 ELSE consecutive_failures+1 END WHERE research_id=?',(success,rid))
    streak=conn.execute('SELECT consecutive_failures FROM runner_health WHERE research_id=?',(rid,)).fetchone()[0]
    if streak >= 32:
        conn.execute("UPDATE research_runners SET status='blocked',reason='consecutive_source_failures' WHERE research_id=? AND status='running'",(rid,))
        if conn.execute('SELECT changes()').fetchone()[0]:
            conn.execute("UPDATE researches SET status='blocked' WHERE id=?",(rid,))
            event(conn,rid,'runner_state',{'status':'blocked','reason':'consecutive_source_failures','consecutive_failures':streak})


def atomic_save(rid, operation_id, record, evidence, *, connection=None):
    """Commit record, all evidence and the replay receipt together, or roll back all."""
    from contextlib import nullcontext
    from app.fact_verification import save_fact_evidence
    payload = json.dumps([record, evidence], ensure_ascii=False, sort_keys=True, allow_nan=False)
    fingerprint = hashlib.sha256(payload.encode()).hexdigest()
    with (connect() if connection is None else nullcontext(connection)) as conn:
        replay = conn.execute("SELECT * FROM runner_operations WHERE research_id=? AND operation_id=?", (rid, operation_id)).fetchone()
        if replay:
            if replay["fingerprint"] != fingerprint:
                raise ValueError("operation_id already used with different data")
            return json.loads(replay["response"])
        result = storage.save_extracted_record_with_status(rid, record["record_type"], record["data"], record["source_url"], _connection=conn)
        ids = []
        for item in evidence:
            saved = save_fact_evidence(rid, result.record_id, _connection=conn, **item)
            ids.append(saved.evidence_id)
        review = conn.execute("SELECT review_status FROM extracted_records WHERE id=?", (result.record_id,)).fetchone()[0]
        response = {"record_id": result.record_id, "created": result.created, "evidence_ids": ids, "review_status": review}
        conn.execute("INSERT INTO runner_operations VALUES(?,?,?,?)", (rid, operation_id, fingerprint, json.dumps(response)))
        return response
