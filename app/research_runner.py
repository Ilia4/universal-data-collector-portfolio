"""One checkpoint per RQ job. A periodic dispatcher recovers lost jobs/leases."""
from __future__ import annotations

import json
import hashlib
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

from app import storage
from app import hermes_runner as hermes
from app import research_runner_store as store
from app import runner_sources
from app import research_planner as planner
from app.artifacts import create_export_artifact, get_artifact, confirm_artifact_delivered
from app.crawler import normalize_page_url, read_page, PageReadError
from app.search_multi import search_multi
from app.runner_contract import (counted_categories, field_requirements, usable_source,
                                 target_reached, progress_text, normalize_required_types,
                                 interleave_by_type, plan_summary_text, completion_detail,
                                 declared_type_count)

LEASE_SECONDS = 420  # Greater than the 300-second RQ timeout and 180-second Hermes turn.
MAX_ATTEMPTS = 3


def _bound_source(connection, url, hashes):
    """Resolve wire-equivalent URLs without relaxing content-hash fencing.

    Pydantic serializes Unicode URL paths to percent encoding. Old snapshots
    and checkpoints may use either representation; neither is a new source.
    Encoded reserved separators remain distinct (e.g. %2F is not /).
    """
    from pydantic import AnyHttpUrl
    wire = str(AnyHttpUrl(normalize_page_url(url)))
    aliases = [(key,digest) for key,digest in hashes.items()
               if str(AnyHttpUrl(normalize_page_url(key))) == wire]
    if not aliases or len({digest for _,digest in aliases}) != 1:
        raise ValueError('Analysis cited an unread or ambiguous source')
    expected = aliases[0][1]
    keys = list(dict.fromkeys([normalize_page_url(url), *[key for key,_ in aliases]]))
    snapshots = [connection.execute('SELECT * FROM page_snapshots WHERE normalized_url=?',(key,)).fetchone() for key in keys]
    snapshots = [s for s in snapshots if s is not None]
    if not snapshots or any(s['content_hash'] != expected for s in snapshots):
        raise ValueError('Analysis cited a changed source')
    return snapshots[0]


def _ask(rid, token, payload):
    started = time.monotonic()
    response = hermes.ask(payload)
    with store.connect() as conn:
        store.fence(conn, rid, token)
        store.event(conn, rid, "runner_analysis", {
            "duration_ms": round((time.monotonic()-started)*1000),
            "tokens": response.get("tokens", {}),
            "session_id": response.get("session_id"), "call_id":payload.get("_udc_call_id"),
            "budget_mode": "tokens_monitoring_only"})
    return response["data"]


def _queries(conn, rid, queries, category_id=None, context=None):
    if not isinstance(queries, list) or len(queries) > 20:
        raise ValueError("Hermes queries must be a list of at most 20 strings")
    count = 0
    for query in queries:
        if not isinstance(query, str) or not 2 <= len(query.strip()) <= 500:
            raise ValueError("Invalid Hermes query")
        count += store.add_work(conn, rid, "search", query, {**(context or {}), "query": query.strip(), 'category_id':category_id})
    return count


def _validated_ask(rid, token, payload, validate, *, key=None):
    """One model invocation OR validation per RQ job, with durable repair state."""
    key = key or payload["stage"]
    with store.connect() as conn:
        store.fence(conn,rid,token)
        conn.execute("INSERT OR IGNORE INTO runner_model_turns(research_id,turn_key,payload_json) VALUES(?,?,?)",
                     (rid,key,json.dumps(payload,ensure_ascii=False)))
        row = conn.execute("SELECT * FROM runner_model_turns WHERE research_id=? AND turn_key=?",(rid,key)).fetchone()
        row = dict(row)
        if row["status"] == "calling":
            cached = conn.execute("SELECT * FROM runner_model_responses WHERE call_id=?",(row["call_id"],)).fetchone()
            if cached and cached["status"] == "completed":
                receipt = json.loads(cached["response_json"])
                result = receipt["data"]
                conn.execute("UPDATE runner_model_turns SET status='received',response_json=?,received_at=? WHERE research_id=? AND turn_key=?",
                             (json.dumps(result),cached["received_at"],rid,key))
                store.event(conn,rid,"runner_model_response_recovered",{"call_id":row["call_id"],"turn_key":key})
                if not conn.execute("SELECT 1 FROM events WHERE research_id=? AND event_type='runner_analysis' AND json_extract(payload,'$.call_id')=?",(rid,row["call_id"])).fetchone():
                    store.event(conn,rid,"runner_analysis",{"call_id":row["call_id"],"tokens":receipt.get("tokens",{}),
                                "session_id":receipt.get("session_id"),"recovered":True,"budget_mode":"tokens_monitoring_only"})
                return None
            if cached and cached["status"] == "running" and time.time()-cached["started_at"] < 210:
                return None
            # A dead caller without a durable bridge result may retry, bounded
            # by the same two-attempt policy and conservative reservations.
            conn.execute("UPDATE runner_model_turns SET status='pending' WHERE research_id=? AND turn_key=?",(rid,key))
            row["status"] = "pending"
        if row["status"] == "failed":
            raise ValueError("Hermes response did not meet the research contract")
        if row["status"] == "pending":
            if row["attempts"] >= 2:
                conn.execute("UPDATE runner_model_turns SET status='failed' WHERE research_id=? AND turn_key=?",(rid,key))
                return None
            if not store.reserve(conn,rid,token,analysis=1):
                return None
            call_id = uuid4().hex
            conn.execute("UPDATE runner_model_turns SET status='calling',attempts=attempts+1,call_id=? WHERE research_id=? AND turn_key=?",(call_id,rid,key))
            request_payload = {**json.loads(row["payload_json"]),"_udc_call_id":call_id}
        else:
            request_payload = None
    if request_payload is not None:
        result = _ask(rid,token,request_payload)
        with store.connect() as conn:
            store.fence(conn,rid,token)
            conn.execute("UPDATE runner_model_turns SET status='received',response_json=?,received_at=? WHERE research_id=? AND turn_key=? AND call_id=?",
                         (json.dumps(result,ensure_ascii=False),datetime.now(UTC).isoformat(),rid,key,call_id))
        return None  # Validation/repair is always another job, never a second call here.

    result = json.loads(row["response_json"])
    try:
        if len(json.dumps(result,ensure_ascii=False).encode()) > 60000:
            raise ValueError("Analysis JSON must be at most 60000 bytes")
        validate(result)
    except (ValueError,TypeError,KeyError) as error:
        repaired = {**json.loads(row["payload_json"]),"validation_feedback":str(error)[:2000],
                    "previous_response":result if len(json.dumps(result))<60000 else {"error":"response_too_large"},
                    "repair_instruction":"Correct JSON to the stated schema. Do not invent facts or weaken source checks."}
        with store.connect() as conn:
            store.fence(conn,rid,token)
            conn.execute("UPDATE runner_model_turns SET status=?,payload_json=?,error=? WHERE research_id=? AND turn_key=?",
                         ("pending" if row["attempts"]<2 else "failed",json.dumps(repaired),str(error)[:2000],rid,key))
            store.event(conn,rid,"runner_model_validation_failed",{"turn_key":key,"attempts":row["attempts"]})
        return None
    with store.connect() as conn:
        store.fence(conn,rid,token)
        conn.execute("UPDATE runner_model_turns SET status='validated',response_json=? WHERE research_id=? AND turn_key=?",(json.dumps(result),rid,key))
    return {"data":result,"checked_at":row["received_at"]}


def _plan(rid, token, task, status):
    categories = counted_categories(task)
    def validate(result):
        fields = result.get("required_fields")
        if not isinstance(fields,list) or not 1 <= len(fields) <= 100 or any(not isinstance(x,str) or not x.startswith("data.") or len(x)>500 for x in fields):
            raise ValueError("required_fields must be nonempty array of data.field strings")
        queries = result.get("queries")
        if not isinstance(queries,list) or not 1 <= len(queries) <= 20 or any(not isinstance(x,str) or not 2 <= len(x.strip()) <= 500 for x in queries):
            raise ValueError("queries must be array of 1–20 search strings")
        optional = result.get('optional_fields', [])
        if not isinstance(optional,list) or len(optional)>100 or any(not isinstance(x,str) or not x.startswith('data.') for x in optional):
            raise ValueError('optional_fields must be data.field strings')
        labels=result.get('field_labels',{})
        if not isinstance(labels,dict) or len(labels)>512 or any(not isinstance(k,str) or not isinstance(v,str) or not 1<=len(v)<=120 for k,v in labels.items()):
            raise ValueError('field_labels must map fields to bounded human-readable labels')
        required, optional = field_requirements(task, result)
        from app.fact_verification import _field_path_tokens
        for path in required+optional:_field_path_tokens(path)
        named_types = normalize_required_types(result.get('required_types'))
        declared = declared_type_count(task)
        if declared and not categories and declared <= status['target'] and len(named_types) < declared:
            raise ValueError(f'The task says it contains {declared} object types; required_types must list all {declared} (label + aliases)')
        if categories and not any(path in {'data.name','data.title','data.id','data.identifier'} or result.get('field_roles',{}).get(path) in {'name','identity'} for path in required):
            raise ValueError('Categorized objects need a required, source-backed identity field')
        if categories:
            grouped = result.get('category_queries')
            if not isinstance(grouped,list) or len(grouped)!=len(categories) or {q.get('category_id') for q in grouped if isinstance(q,dict)} != {c['id'] for c in categories}:
                raise ValueError('Provide category_queries for every requested category')
            for group in grouped:
                if not isinstance(group.get('queries'),list) or not 1<=len(group['queries'])<=20 or any(not isinstance(q,str) or not 2<=len(q)<=500 for q in group['queries']):
                    raise ValueError('Each category needs 1–20 queries')
    result = _validated_ask(rid, token, {
        "stage": "plan", "task": task, "target": status["target"],
        'categories':categories,
        "schema": {"required_fields": ["data.name"], 'optional_fields':[], 'field_roles':{'data.name':'name'},
                   'required_types':[], 'requirement_notes':'optional: how an ambiguous mandatory/optional wording was read',
                   'language':'language code matching user request','field_labels':{'data.name':'Human-readable label in user language'},
                   "queries": ["search string"], 'category_queries':[{'category_id':c['id'],'queries':[c['label']+' source discovery']} for c in categories]},
        "instructions": "Discover objects matching the task, using arbitrary types and fields. Separate required_fields from optional_fields. Every attribute the user asks to collect for each object is REQUIRED unless the user qualified it as optional (e.g. 'if found', 'if available', 'when possible'); only qualified attributes go to optional_fields. 'Confirmed X' makes confirmation of X mandatory. Identity fields are always required. When the user states an explicit mandatory subset, the remaining listed attributes are optional. If the wording is ambiguous, treat the field as required and explain the reading in requirement_notes. If the task names two or more distinct object types WITHOUT per-type counts (e.g. '5 objects of two types: A and B'), return required_types as [{label, aliases}] (aliases = other spellings/abbreviations of that type) so each named type is covered by at least one confirmed object; leave it empty when counts per type are given (categories) or only one type is named. Unknowns must be omitted/null; never fabricate them. Contact scope is metadata, not a mandatory factual field unless explicitly requested. Source URL is record metadata, not a required data.source_url. queries is 1–20 plain search strings. For categories provide category_queries with the exact supplied category_id and at least one targeted query for EACH category; do not change counts or omit categories. Return the schema object, no envelope."}, validate,key="plan" if not status["generation"] else f"plan:reopen:{status['generation']}")
    if result is None:
        return
    result = result["data"]
    result['required_fields'], result['optional_fields'] = field_requirements(task,result)
    # Persisted at admission, including before the first model call. Historical
    # plans without a version remain legacy, even when replanned/reopened.
    result.update(contract_version=2,categories=categories,phone_policy_version=1,plan_notified=not status.get('target_channel'),
                  planner_version=(status['plan'] or {}).get('planner_version', 0))
    if categories and 'data.type' not in result['required_fields']:
        result['required_fields'].append('data.type')
        result['optional_fields'] = [f for f in result['optional_fields'] if f!='data.type']
    # Types named without counts: a coverage floor (>=1 confirmed per type), never
    # a quota split. Explicit counted categories take precedence.
    types = [] if categories else normalize_required_types(result.get('required_types'))
    if len(types) > status['target']:
        types = []
    result['required_types'] = types
    # Advisory text only: a too-long or odd note is trimmed, never a reason to
    # reject an otherwise valid plan (live run bea67e14 was blocked by this).
    notes = result.get('requirement_notes')
    result['requirement_notes'] = notes.strip()[:500] if isinstance(notes, str) and notes.strip() else None
    if types and 'data.type' not in result['required_fields']:
        result['required_fields'].append('data.type')
        result['optional_fields'] = [f for f in result['optional_fields'] if f!='data.type']
    result['queries'] = interleave_by_type(result.get('queries'), types)
    fields = result.get("required_fields")
    with store.connect() as conn:
        store.fence(conn,rid,token)
        store.event(conn,rid,"runner_plan_response",result)
    if not isinstance(fields, list) or not fields or any(not isinstance(x, str) or not x.startswith("data.") for x in fields):
        raise ValueError("Hermes plan needs explicit required_fields")
    with store.connect() as conn:
        store.fence(conn, rid, token)
        conn.execute("UPDATE research_runners SET plan_json=? WHERE research_id=?", (json.dumps(result), rid))
        if categories:
            for group in result['category_queries']:
                if not _queries(conn,rid,group['queries'],group['category_id']):
                    category=next(c for c in categories if c['id']==group['category_id'])
                    _queries(conn,rid,[category['label']+' '+group['queries'][0]],group['category_id'])
        else:_queries(conn, rid, result.get("queries"))
        conn.execute("UPDATE research_runners SET plan_json=? WHERE research_id=?", (json.dumps(result), rid))
        store.event(conn, rid, "runner_planned", result)


def _search(rid, token, item):
    with store.connect() as conn:
        if not store.reserve(conn, rid, token, searches=1):
            return
        conn.execute("UPDATE runner_work SET status='running',attempts=attempts+1 WHERE id=?", (item["id"],))
        store.skip_budget_searches(conn, rid)
    started = time.monotonic()
    try:
        result = search_multi(json.loads(item["payload"])["query"], 20)
        with store.connect() as conn:
            store.fence(conn, rid, token)
            if not result['results']:
                store.source_progress(conn, rid, success=False)
            for source in result["results"]:
                try:
                    url = normalize_page_url(source["url"])
                except (KeyError, ValueError):
                    continue
                request = json.loads(item['payload'])
                payload = {"url": url, "title": str(source.get("title") or ""), "providers": source.get("providers", []),
                           'category_id': request.get('category_id'), 'candidate_id': request.get('candidate_id'),
                           'purpose': request.get('purpose', 'discovery'), 'fields':request.get('fields',[]),
                           'snippet':str(source.get('content') or '')[:2000], 'content_type':str(source.get('content_type') or ''),
                           'confirmed_fields':request.get('confirmed_fields',0), 'required_count':request.get('required_count',1)}
                added = store.add_work(conn, rid, "page", url, payload)
                if not added and request.get('candidate_id'):
                    # Reuse a previously read snapshot for this candidate without
                    # overwriting completed work or spending another page read.
                    existing = conn.execute("SELECT status FROM runner_work WHERE research_id=? AND kind='page' AND key=?", (rid,url)).fetchone()
                    cached = conn.execute("SELECT 1 FROM page_snapshots WHERE normalized_url=?", (url,)).fetchone()
                    if existing and existing['status'] in {'read','analyzed','done'} and cached:
                        replay_key = f"candidate:{request['candidate_id']}:{url}"
                        if store.add_work(conn, rid, 'page', replay_key, payload):
                            conn.execute("UPDATE runner_work SET status='read' WHERE research_id=? AND kind='page' AND key=?", (rid, replay_key))
                    elif existing and existing['status'] == 'pending':
                        conn.execute("UPDATE runner_work SET payload=json_set(payload,'$.candidate_id',?) WHERE research_id=? AND kind='page' AND key=?", (request['candidate_id'],rid,url))
            conn.execute("UPDATE runner_work SET status='done',error=NULL WHERE id=?", (item["id"],))
            store.event(conn, rid, "search_completed", {
                "query": json.loads(item["payload"])["query"], "found": len(result["results"]),
                "providers_used": result.get("providers_used", []), "provider_errors": result.get("provider_errors", []),
                "queue_wait_ms": round((time.time()-json.loads(item["payload"]).get("queued_at", time.time()))*1000),
                "duration_ms": round((time.monotonic()-started)*1000)})
    except Exception as error:
        _retry(rid, token, item, type(error).__name__, True)


def _retry(rid, token, item, error, retryable):
    with store.connect() as conn:
        store.fence(conn, rid, token)
        row = conn.execute("SELECT attempts FROM runner_work WHERE id=?", (item["id"],)).fetchone()
        again = retryable and row[0] < MAX_ATTEMPTS
        conn.execute("UPDATE runner_work SET status=?,next_at=?,error=? WHERE id=?",
                     ("pending" if again else "failed", time.time()+min(300, 5*2**row[0]), error, item["id"]))
        store.event(conn, rid, "runner_work_error", {"work_id": item["id"], "error": error, "retryable": again})
        store.source_progress(conn, rid, success=False)


def _read(rid, token, items, max_parallel=3):
    admitted = []
    with store.connect() as conn:
        for item in items:
            if len(admitted) >= max_parallel:
                break
            source = json.loads(item["payload"])
            domain = urlsplit(source["url"]).hostname
            cooldown = conn.execute("SELECT next_at FROM runner_domains WHERE research_id=? AND domain=?", (rid, domain)).fetchone()
            if cooldown and cooldown[0] > time.time():
                continue
            # One network attempt per reservation, including retries after failures.
            current=store.fence(conn,rid,token)
            used,limits=json.loads(current['used_json']),json.loads(current['limits_json'])
            if admitted and (used.get('reads',0)+int(item['attempts']==0)>limits['reads'] or used.get('attempts',0)+1>limits['attempts']):
                break  # First persist/analyze admitted reads; do not strand them.
            if not store.reserve(conn, rid, token, reads=int(item["attempts"] == 0), attempts=1):
                break
            conn.execute("INSERT INTO runner_domains VALUES(?,?,?) ON CONFLICT(research_id,domain) DO UPDATE SET next_at=excluded.next_at", (rid, domain, time.time()+2))
            conn.execute("UPDATE runner_work SET status='running',attempts=attempts+1 WHERE id=?", (item["id"],))
            admitted.append(item)

    def one(item):
        url = json.loads(item["payload"])["url"]
        started = time.monotonic()
        try:
            page = read_page(url, research_id=rid, max_attempts=1)
            problem = runner_sources.source_problem(page.get('text'))
            if problem:
                error = PageReadError(problem,'Source is empty, insufficient or an access challenge; no bypass attempted',url,retryable=False)
                error.text_length = len(page.get('text') or '')
                raise error
            return item, page, None, round((time.monotonic()-started)*1000)
        except Exception as error:
            return item, None, error, round((time.monotonic()-started)*1000)

    if not admitted:
        return
    with ThreadPoolExecutor(max_workers=len(admitted)) as pool:
        results = list(pool.map(one, admitted))
    for item, page, error, duration in results:
        source = json.loads(item["payload"])
        if error:
            code = error.code if isinstance(error, PageReadError) else type(error).__name__
            retryable = isinstance(error, PageReadError) and error.retryable
            _retry(rid, token, item, code, retryable)
            with store.connect() as conn:
                store.fence(conn, rid, token)
                conn.execute("UPDATE runner_domains SET next_at=? WHERE research_id=? AND domain=?", (time.time()+60, rid, urlsplit(source["url"]).hostname))
                store.event(conn, rid, "page_error", {**source, "error": code, "text_length":getattr(error,'text_length',None), "duration_ms": duration})
        else:
            with store.connect() as conn:
                store.fence(conn, rid, token)
                conn.execute("UPDATE runner_work SET status='read',result_json=?,error=NULL WHERE id=?",
                             (json.dumps({"url": page["url"], "content_hash": page["content_hash"]}), item["id"]))
                store.source_progress(conn, rid, success=True)
                store.event(conn, rid, "page_read", {**source, "content_hash": page["content_hash"], "text_length": len(page["text"]), "duration_ms": duration})


def _fragments(text, task, size=25000):
    """Deterministic bounded excerpts; full snapshots remain in UDC for verification."""
    if len(text) <= size:
        return text
    words = set(task.casefold().split())
    chunks = [(i, text[i:i+1500]) for i in range(0, len(text), 1500)]
    ranked = sorted(chunks, key=lambda x: (-sum(w in x[1].casefold() for w in words if len(w)>3), x[0]))
    chosen = sorted(ranked[:size//1500])
    return "\n[…]\n".join(chunk for _, chunk in chosen)


def _analyze(rid, token, item, task, status):
    source = json.loads(item["payload"])
    snapshot = storage.get_page_snapshot(source["url"])
    if not snapshot:
        raise ValueError("Snapshot missing; cannot substantiate analysis")
    with store.connect() as conn:
        if planner.enabled(conn,rid) and planner.duplicate_analysis(conn,rid,item,snapshot,status['plan']):
            store.fence(conn,rid,token)
            conn.execute("UPDATE runner_work SET status='skipped_policy',error='duplicate_content_context' WHERE id=?",(item['id'],))
            planner.decision(conn,rid,item['id'],'duplicate_content_context',url=source['url'])
            return
    problem = runner_sources.source_problem(snapshot['text'])
    if problem:
        _retry(rid,token,item,problem,False)
        with store.connect() as conn:
            store.event(conn,rid,'page_error',{**source,'error':problem,'text_length':len(snapshot['text'])})
        return
    candidates = []
    saved_objects = []
    existing_records = []
    source_hashes = {source["url"]: snapshot["content_hash"]}
    with store.connect() as conn:
        for saved in conn.execute("SELECT id,data_json FROM extracted_records WHERE research_id=? ORDER BY created_at DESC LIMIT 50", (rid,)):
            if len(saved['data_json']) <= 2000:
                saved_objects.append(json.loads(saved['data_json']))
                existing_records.append({'existing_record_id':saved['id'],'data':json.loads(saved['data_json'])})
        for row in conn.execute("SELECT candidate_key,payload FROM runner_candidates WHERE research_id=? AND reason='insufficient_evidence_or_required_fields' ORDER BY rowid DESC", (rid,)):
            candidate = json.loads(row["payload"])
            name = runner_sources.candidate_name(candidate)
            if status['plan'].get('planner_version'):
                name=planner.identity_name(conn,rid,candidate)
            explicit = source.get('candidate_id') == row['candidate_key']
            same_host = urlsplit(candidate['source_url']).hostname == urlsplit(source['url']).hostname
            if not (explicit or same_host or (name and name.casefold() in snapshot['text'].casefold())):
                continue
            if len(row["payload"]) > 8000:
                if not status['plan'].get('planner_version'):
                    continue
                # The full durable candidate is merged/validated at commit. Send
                # bounded identifying data and deficits, not repeated old quotes.
                candidate = {k:candidate[k] for k in ('record_type','source_url','category_id','existing_record_id') if k in candidate}
                original=json.loads(row['payload'])
                candidate['data']={}
                for k,v in original.get('data',{}).items():
                    proposed={**candidate['data'],k:v}
                    if not isinstance(v,(dict,list)) and len(json.dumps(proposed,ensure_ascii=False))<=3500:
                        candidate['data']=proposed
                candidate['identity_hint']=name
                candidate['missing_fields']=planner.needs(conn,original,status['plan']['required_fields'])
                candidate['_source_hashes']=original.get('_source_hashes',{})
            source_hashes.update(candidate.pop("_source_hashes", {}))
            candidates.append({"candidate_id": row["candidate_key"], **candidate})
            if len(candidates) >= 5:
                break
    source_hashes[source["url"]] = snapshot["content_hash"]
    analysis_key=f"extract:{item['id']}:{snapshot['content_hash']}"
    if status['generation']:analysis_key+=f":reopen:{status['generation']}"
    if status['plan'].get('revision'):analysis_key+=f":contract:{status['plan']['revision']}"
    def validate(result):
        from app.main import ExtractedRecordRequest, FactEvidenceRequest
        from app.fact_verification import _normalized_quote
        records = result.get("records",[])
        if not isinstance(records,list) or len(records)>20:
            raise ValueError("records must be an array of at most 20 objects")
        for record in records:
            normalized_record = ExtractedRecordRequest.model_validate(record).model_dump(mode="json")
            record.update(normalized_record)
            if status.get('categories') and record.get('category_id') not in {c['id'] for c in status['categories']}:
                raise ValueError('Each object must declare one valid requested category_id')
            if type(record.get("matches_task")) is not bool:
                raise ValueError("matches_task must be boolean")
            # Structured decision fields are optional (older cached turns and
            # existing tests never set them) but validated when present, so a
            # malformed value triggers the normal repair loop rather than
            # silently persisting junk. Absence changes nothing: every
            # consumer below treats a missing value exactly like before.
            decision = record.get("decision")
            if decision is not None and decision not in {"accept","reject","needs_more_info","duplicate"}:
                raise ValueError("decision must be one of accept, reject, needs_more_info, duplicate")
            decision_reasoning = record.get("decision_reasoning")
            if decision_reasoning is not None and (not isinstance(decision_reasoning,str) or len(decision_reasoning)>2000):
                raise ValueError("decision_reasoning must be a string of at most 2000 characters")
            # A stated decision must agree with matches_task; a contradiction
            # (e.g. matches_task=true with decision=reject) is refused here,
            # the same as any other malformed contract response, rather than
            # silently saved. decision=duplicate asserts a link was offered.
            if decision == "reject" and record.get("matches_task") is not False:
                raise ValueError("decision=reject requires matches_task=false")
            if decision in {"accept","needs_more_info","duplicate"} and record.get("matches_task") is not True:
                raise ValueError(f"decision={decision} requires matches_task=true")
            if decision == "duplicate" and not (record.get("candidate_id") or record.get("existing_record_id")):
                raise ValueError("decision=duplicate requires a candidate_id or existing_record_id")
            identity_decision = record.get("identity_decision")
            if identity_decision is not None and identity_decision not in {"same_entity","different_entity","uncertain"}:
                raise ValueError("identity_decision must be one of same_entity, different_entity, uncertain")
            identity_reasoning = record.get("identity_reasoning")
            if identity_reasoning is not None and (not isinstance(identity_reasoning,str) or len(identity_reasoning)>2000):
                raise ValueError("identity_reasoning must be a string of at most 2000 characters")
            facts = record.get("evidence",[])
            if not isinstance(facts,list) or len(facts)>100:
                raise ValueError("evidence must be an array of at most 100 facts")
            normalized_facts = []
            for fact in facts:
                normalized_facts.append(FactEvidenceRequest.model_validate(fact).model_dump(mode="json"))
                with store.connect() as connection:
                    page = dict(_bound_source(connection,normalized_facts[-1]['source_url'],source_hashes))
                normalized_facts[-1]['source_url'] = page['normalized_url']
                if fact["result"] in {"source_supported","conflicting"}:
                    if page is None or runner_sources.source_problem(page['text']) or _normalized_quote(fact["excerpt"]) not in _normalized_quote(page["text"]):
                        raise ValueError("Evidence excerpt must be a real quote in the supplied page")
            record["evidence"] = normalized_facts
        for key, maximum in (("queries",20),("urls",10)):
            values = result.get(key,[])
            if not isinstance(values,list) or len(values)>maximum or any(not isinstance(x,str) for x in values):
                raise ValueError(f"Invalid {key}")
        labels=result.get('field_labels',{})
        if not isinstance(labels,dict) or len(labels)>512 or any(not isinstance(k,str) or not isinstance(v,str) or not 1<=len(v)<=120 for k,v in labels.items()):
            raise ValueError('Invalid field labels')
    result = _validated_ask(rid, token, {
        "stage": "extract", "task": task, "required_fields": status["plan"]["required_fields"],
        'optional_fields':status['plan'].get('optional_fields',[]),
        'categories':status.get('categories',[]),
        'required_types':status['plan'].get('required_types',[]),
        'type_instructions': 'When required_types is non-empty, data.type must use the exact label of the required type the object belongs to (or a listed alias). Every required type must end up with at least one confirmed object, so favor sources for the types that are still uncovered.',
        'category_instructions': 'For categorized tasks include category_id on each record, using exactly one of the supplied IDs. It must match the actual object type substantiated in data.type and its evidence. Full categories do not need more objects. Optional unknown fields do not block an otherwise confirmed object; never invent them.',
        "existing_candidates": candidates,
        'incomplete_object_instructions': 'Return source-backed named objects even when a required contact is missing. Include only established fields and their exact evidence; omit unknown fields. They will be retained as incomplete candidates, NOT counted as confirmed. For existing_candidates keep the exact candidate_id and entity identity. Seek their missing fields across accessible official sites, directories, registries, procurement documents and regional sources; do not restrict searches to one domain. Never transfer a parent/company telephone to a branch without source evidence explicitly associating it with that branch. General company contacts are operator_shared, never individual/department by assumption. Challenge pages/CAPTCHA are not evidence; never bypass access controls.',
        'phone_proof_instructions': 'For each telephone store data.contact_proofs: [{field_path:"data.phone (or actual nested path)",value:"exact phone",owner:"exact object name",purpose:"main|department|headquarters|unknown",contact_scope:"individual|department|operator_shared (omit if unknown)",source_url:"read URL",excerpt:"exact quote explicitly containing BOTH specific object name and telephone"}]. Main contact of an object that is itself a branch may have scope department but purpose main. A settlements/sales/other department phone is purpose department, NOT main. A parent-company phone is purpose headquarters, scope operator_shared. Never relabel these as main to fill a quota. Unknown ownership stays a candidate. One official source or two independent other sources must establish the relation. Flag potentially_outdated evidence and preserve real publication/source update dates; never invent dates. Evidence for the phone field is still required. Retain alternate-purpose numbers in data.contacts objects with type phone, value, owner, purpose and contact_scope (omit unknown scope); they must not replace the required main data.phone. Return proofs for the actual paths in contacts. Do not discard a published parent/department contact when a main contact is later found.',
        "already_saved_objects": saved_objects,
        "existing_records": existing_records,
        "enrichment_instructions": "When a read source genuinely describes an existing entity, return its existing_record_id and source-backed identifying attributes, newly confirmed fields, contact_proofs and evidence. Keep different branches distinct. Never infer identity from shared phones or similar names. Missing fields can be filled; conflicting populated values remain alternative evidence, not automatic replacements. Return exact newly read evidence, not copied historical claims. Existing records lacking required proof must be rechecked, not discarded as duplicates.",
        "identity_instructions": "The target counts distinct entities, not sources or record_type labels. Do not re-create already_saved_objects under another type or from another website. For exact-name collisions supply source-backed disambiguating attributes (e.g. address, stable identifier). Never invent them. Return targeted queries for other distinct entities when this page repeats an existing object.",
        "source": {"url": source["url"], "content_hash": snapshot["content_hash"], "untrusted_text": _fragments(snapshot["text"], task)},
        "schema": {"records": [{"record_type": "any_type", "data": {}, "source_url": source["url"], "matches_task": True,
                                "decision": "accept", "decision_reasoning": "which task criteria are met or unmet, briefly",
                                "identity_decision": "same_entity", "identity_reasoning": "specific shared evidence (address/identifier/branch number/explicit source statement) -- only when linking a candidate_id or existing_record_id",
                                **({'category_id':status['categories'][0]['id']} if status.get('categories') else {}),
                                "evidence": [{"field_path": "data.name", "value": "exact value", "source_url": source["url"], "excerpt": "exact quote", "result": "source_supported", "doubt_reason": None, "source_accessible": True, "source_readable": True, "subject_match": True, "field_match": True, "source_type": "unknown"}]}],
                   'field_labels':{'data.name':'Human-readable column label in the language of the task; supply labels for all returned data fields'},
                   "queries": ["additional targeted query"], "urls": ["https://official.example/contact"]},
        "instructions": "Extract only objects meeting the task. Use arbitrary types/fields. Omit unknowns. Contact scopes: individual/department/operator_shared, never invent scope. Evidence source_type MUST be exactly one of official, third_party, unknown. Evidence result MUST be exactly one of source_supported, conflicting, unverified. Evidence booleans must be true/false, not descriptions. Evidence quotes MUST occur in source text and support the specific field and entity. Do not use snippets as evidence. For an existing candidate, return its exact candidate_id and newly established fields/evidence; existing data and evidence will be retained. Do not associate a different entity or branch. Add targeted follow-up searches or pages when fields are missing. Return at most 20 objects, 10 URLs, 20 queries. "
        "decision_instructions: set decision to accept|reject|needs_more_info|duplicate reflecting matches_task and whether a candidate_id/existing_record_id is linked, with a short decision_reasoning naming which task criteria are met or unmet. decision=reject MUST match matches_task=false and the other three MUST match matches_task=true, or the response is refused: reject discards the object outright (nothing is saved and nothing further is searched for it), so never combine it with matches_task=true to half-keep something you are rejecting. When you return a candidate_id or existing_record_id, also set identity_decision to same_entity, different_entity or uncertain with identity_reasoning citing the SPECIFIC shared evidence (shared address, identifier, branch number, or an explicit source statement linking the names) -- a name resemblance alone is not enough. This has a real, not advisory, effect: different_entity keeps the objects permanently separate instead of merging; uncertain is only a hesitation: the server merges anyway when its own structural check (same name, no conflicting address/branch number/identifier) agrees, and otherwise parks the object for human disambiguation -- use uncertain, not same_entity, whenever you are not genuinely sure, and different_entity only when you positively know they differ. Required facts still need their own quoted, independently-verified evidence regardless of what you set here: accept/same_entity never substitute for that verification."},validate,key=analysis_key)
    if result is None:
        return
    checked_at, result = result["checked_at"], result["data"]
    records, urls = result.get("records", []), result.get("urls", [])
    if not isinstance(records, list) or len(records)>20 or not isinstance(urls, list) or len(urls)>10:
        raise ValueError("Hermes analysis exceeds schema limits")
    for record in records:
        for fact in record.get("evidence", []):
            fact.pop("checked_at", None)  # The adapter records when this analysis actually ran.
    with store.connect() as conn:
        store.fence(conn, rid, token)
        checkpoint = {"analysis": result, "index": 0, "checked_at": checked_at, "content_hash": snapshot["content_hash"], "source_hashes": source_hashes, 'plan_revision':status['plan'].get('revision',0)}
        conn.execute("UPDATE runner_work SET status='analyzed',result_json=? WHERE id=?", (json.dumps(checkpoint), item["id"]))


class PageFinalizationError(RuntimeError):
    """Page-level follow-up commit failed; the object checkpoint is preserved."""


def _commit_analysis(rid, token, item, status):
    """Object validation failures are durable review items, not global outages."""
    try:
        _commit_analysis_transaction(rid,token,item,status)
    except ValueError as error:
        # The original transaction has fully rolled back. Never catch database,
        # I/O, lease or arbitrary programming failures as bad model data.
        with store.connect() as conn:
            store.fence(conn,rid,token)
            current=conn.execute('SELECT status,result_json FROM runner_work WHERE id=? AND research_id=?',(item['id'],rid)).fetchone()
            if current is None or current['status']!='analyzed' or current['result_json']!=item['result_json']:
                return
            checkpoint=json.loads(current['result_json'])
            index=checkpoint['index'];records=checkpoint['analysis']['records']
            proposal=records[index]
            key='review:'+item['id']+':'+str(index)
            conn.execute('INSERT OR IGNORE INTO runner_candidates VALUES(?,?,?,?)',
                (rid,key,json.dumps(proposal,ensure_ascii=False),'object_processing_requires_review'))
            store.event(conn,rid,'runner_object_requires_review',{'work_id':item['id'],'record_index':index,
                'candidate_id':key,'error':str(error)[:1000],'proposal':proposal})
            checkpoint['index']=index+1
            conn.execute('UPDATE runner_work SET status=?,result_json=? WHERE id=?',
                ('analyzed',json.dumps(checkpoint,ensure_ascii=False),item['id']))
            conn.execute('UPDATE research_runners SET failures=0 WHERE research_id=?',(rid,))
    # Deliberately outside the object-error handler and its transaction. A page
    # finalization failure must neither quarantine nor reprocess the last object.
    _finalize_analysis(rid,token,item['id'])


def _finalize_analysis(rid, token, work_id):
    try:
        _finalize_analysis_transaction(rid,token,work_id)
    except Exception as error:
        raise PageFinalizationError('Page follow-up finalization failed') from error


def _finalize_analysis_transaction(rid, token, work_id):
    """Atomically commit all page outputs once, using the current checkpoint."""
    with store.connect() as conn:
        store.fence(conn,rid,token)
        item=conn.execute('SELECT * FROM runner_work WHERE id=? AND research_id=?',(work_id,rid)).fetchone()
        if item is None or item['status']!='analyzed':
            return
        checkpoint=json.loads(item['result_json'])
        result=checkpoint['analysis'];records=result.get('records',[])
        if checkpoint['index']<len(records):
            return
        source=json.loads(item['payload'])
        plan=json.loads(conn.execute('SELECT plan_json FROM research_runners WHERE research_id=?',(rid,)).fetchone()[0])
        snapshot=conn.execute('SELECT content_hash FROM page_snapshots WHERE normalized_url=?',(source['url'],)).fetchone()
        if checkpoint.get('plan_revision',0)!=plan.get('revision',0) or snapshot is None or snapshot[0]!=checkpoint['content_hash']:
            store.event(conn,rid,'runner_finalization_requires_reanalysis',{'work_id':work_id,'checkpoint':checkpoint})
            conn.execute("UPDATE runner_work SET status='read',result_json=NULL WHERE id=?",(work_id,))
            return
        labels=plan.get('field_labels',{})
        allowed={'data.'+field for record in records for field in record['data']}
        labels.update({k:v for k,v in result.get('field_labels',{}).items() if k in allowed})
        plan['field_labels']=dict(list(labels.items())[:512])
        conn.execute('UPDATE research_runners SET plan_json=? WHERE research_id=?',(json.dumps(plan,ensure_ascii=False),rid))
        context={k:source[k] for k in ('candidate_id','purpose','fields','confirmed_fields','required_count') if k in source}
        _queries(conn,rid,result.get('queries',[]),source.get('category_id'),context if planner.enabled(conn,rid) else None)
        for url in result.get('urls',[]):
            normalized=normalize_page_url(url)
            store.add_work(conn,rid,'page',normalized,{**(context if planner.enabled(conn,rid) else {}),'url':normalized,'providers':[],'category_id':source.get('category_id')})
        checkpoint['finalized']=True
        conn.execute("UPDATE runner_work SET status='done',result_json=? WHERE id=?",(json.dumps(checkpoint,ensure_ascii=False),work_id))
        store.event(conn,rid,'runner_page_finalized',{'work_id':work_id})


def _commit_analysis_transaction(rid, token, item, status):
    source = json.loads(item["payload"])
    checkpoint = json.loads(item["result_json"])
    result = checkpoint["analysis"]
    records, urls = result.get("records", []), result.get("urls", [])
    now = checkpoint["checked_at"]
    with store.connect() as conn:
        row = store.fence(conn, rid, token)
        current=conn.execute('SELECT status,result_json FROM runner_work WHERE id=? AND research_id=?',(item['id'],rid)).fetchone()
        if current is None or current['status']!='analyzed' or current['result_json']!=item['result_json']:
            return
        if checkpoint.get('plan_revision',0) != status['plan'].get('revision',0):
            store.event(conn,rid,'runner_analysis_contract_changed',{'work_id':item['id'],'previous_checkpoint':checkpoint})
            conn.execute("UPDATE runner_work SET status='read',result_json=NULL WHERE id=?",(item['id'],))
            return
        snapshot = conn.execute("SELECT content_hash FROM page_snapshots WHERE normalized_url=?", (source["url"],)).fetchone()
        if snapshot is None or snapshot[0] != checkpoint["content_hash"]:
            conn.execute("UPDATE runner_work SET status='read',result_json=NULL WHERE id=?", (item["id"],))
            store.event(conn, rid, "runner_reanalysis_required", {"url": source["url"]})
            return
        # Active analysis may finish on pause; save its checkpoint before stopping.
        index = checkpoint["index"]
        if index>=len(records):
            return
        for record in records[index:index+1]:
            candidate_id = record.get("candidate_id")
            if not candidate_id and planner.enabled(conn,rid):
                stable_key=planner.candidate_key(conn,rid,record)
                if conn.execute("SELECT 1 FROM runner_candidates WHERE research_id=? AND candidate_key=? AND reason='insufficient_evidence_or_required_fields'",(rid,stable_key)).fetchone():
                    candidate_id=stable_key
            old = None
            identity_decision = record.get("identity_decision")
            # Tracks a specific already-saved record Hermes explicitly disputed
            # (or was not confident about) a link to, so the later duplicate
            # scan below cannot silently rediscover and re-propose exactly the
            # link just rejected. None for a merely-pending, unpromoted
            # candidate: it is never in extracted_records, so there is
            # nothing there for that scan to rediscover.
            disputed_record_id = None
            # UNCERTAIN differs from a confident DIFFERENT_ENTITY: the model is
            # not sure either way, so the record is neither merged nor treated
            # as a confidently-new object -- it is forced to human review.
            forced_duplicate_reason = None
            if record.get("matches_task") is not True:
                # A rejected page never touches the candidate/record it was
                # linked to. It is discarded outright below; inheriting or
                # merging data into something the model itself said this page
                # is not about would be pointless and could corrupt it.
                candidate_id = None
            elif candidate_id:
                existing = conn.execute("SELECT payload FROM runner_candidates WHERE research_id=? AND candidate_key=? AND reason='insufficient_evidence_or_required_fields'", (rid,candidate_id)).fetchone()
                if existing is None:
                    raise ValueError("Unknown candidate reference")
                old = json.loads(existing[0])
                # "uncertain" is the model's hesitation, not evidence. When the
                # Python identity check (same name, no conflicting address,
                # branch number or identifier) already agrees, hesitation must
                # not strand the fragment: it is merged exactly as if confirmed.
                # Only a hesitation that the structure does NOT back stays parked.
                if identity_decision == "uncertain":
                    from app.runner_identity import same_target_candidate
                    from app.entity_dedup import entity_signature
                    claimed = entity_signature(record['data'])
                    claims_identity = bool(claimed['names'] or claimed['branch_numbers'] or claimed['identifiers'])
                    structurally_same = same_target_candidate(
                        record['data'] if claims_identity else _merge_data(old['data'], record['data']), old['data'])
                    if structurally_same:
                        identity_decision = "same_entity"
                if identity_decision in ("different_entity", "uncertain"):
                    # The model itself disputes, or is not confident about,
                    # the link it was offered as a hint. Never merge into an
                    # object it does not confidently confirm is the same
                    # real-world entity, even if a structural signal below
                    # would otherwise have allowed it.
                    store.event(conn, rid, "runner_identity_decision", {
                        "candidate_id": candidate_id, "identity_decision": identity_decision,
                        "identity_reasoning": record.get("identity_reasoning"),
                        "outcome": "kept_separate" if identity_decision == "different_entity" else "left_for_review"})
                    if identity_decision == "uncertain":
                        forced_duplicate_reason = "possible_duplicate:identity_requires_disambiguation"
                    disputed_record_id = old.get('existing_record_id')
                    candidate_id = None
                    old = None
                elif old.get('existing_record_id'):
                    record['existing_record_id'] = old['existing_record_id']
                    old = None  # Saved facts must never be re-dated or blindly merged.
            if old:
                # A model-assigned label is not an entity identity. Keep the
                # candidate's original type; actual identity/branch checks
                # remain mandatory before inheriting its data or evidence.
                record['record_type']=old['record_type']
                from app.runner_identity import same_target_candidate
                from app.entity_dedup import entity_signature
                # Whenever the fresh page makes its OWN identity-relevant claim
                # (a name, a branch/filial number, a stable identifier), that
                # claim is checked raw, never pre-filled with the candidate's
                # own old values first: substituting the old object's fields
                # into the new one and then using that blend as "proof" they
                # match would beg the question. A page that claims no such
                # thing at all (e.g. it only supplies a phone or an unrelated
                # field) has nothing to fabricate agreement from -- it relies
                # on the candidate_id link Hermes already asserted, same as
                # before.
                fresh_signal = entity_signature(record['data'])
                identity_claimed = bool(fresh_signal['names'] or fresh_signal['branch_numbers'] or fresh_signal['identifiers'])
                merged_data = _merge_data(old['data'], record['data'])
                if not same_target_candidate(record['data'] if identity_claimed else merged_data, old['data']):
                    raise ValueError('Candidate identity or branch changed')
                if identity_decision:
                    store.event(conn, rid, "runner_identity_decision", {
                        "candidate_id": candidate_id, "identity_decision": identity_decision,
                        "identity_reasoning": record.get("identity_reasoning"), "outcome": "merged"})
                # Identity is already confirmed above by an independent signal
                # (branch number, address, identifiers); only now do we record
                # a differently-phrased name as a confirmed alias, never before.
                from app.entity_dedup import merge_name_variants
                record["data"] = merge_name_variants(merged_data, old["data"])
                # Preserve old evidence; new observations for the same field/source
                # replace the candidate's pending observation, not stored history.
                # Evidence whose field value was superseded (e.g. a branch's own
                # phone replacing an inherited head-office number) would otherwise
                # read as a conflict against the now-current value, so it is
                # carried forward only where it still supports the merged data,
                # or re-pointed at the confirmed alias it established.
                pairs = {(x["field_path"],x["source_url"]) for x in record.get("evidence",[])}
                record["evidence"] = record.get("evidence",[])+_carry_forward_evidence(
                    old.get("evidence",[]), pairs, record["data"])
            if record.get("matches_task") is not True:
                record = {**record, "evidence": []}
            evidence = record.get("evidence", [])
            if not isinstance(evidence, list) or len(evidence)>100:
                raise ValueError("Invalid evidence list")
            for fact in evidence:
                saved_snapshot = _bound_source(conn,fact['source_url'],checkpoint['source_hashes'])
                fact['source_url'] = saved_snapshot['normalized_url']
                fact.setdefault("checked_at", now)
            record['source_url'] = _bound_source(conn,record['source_url'],checkpoint['source_hashes'])['normalized_url']
            record["_source_hashes"] = checkpoint["source_hashes"]
            # Model JSON can be well-typed but semantically contradictory. Reject
            # it before atomic_save, retaining the proposal without retrying the
            # same impossible write or weakening the public evidence contract.
            from app.fact_verification import _validate_evidence, _field_path_tokens
            rejected = []
            for fact in evidence:
                try:
                    _validate_evidence(result=fact['result'],excerpt=fact['excerpt'],
                        doubt_reason=fact.get('doubt_reason'),source_accessible=fact['source_accessible'],
                        source_readable=fact['source_readable'],subject_match=fact.get('subject_match'),
                        field_match=fact.get('field_match'),source_type=fact['source_type'])
                except ValueError as error:
                    rejected.append({'evidence':fact,'reason':str(error)})
            if rejected:
                import copy
                pending=copy.deepcopy(record)
                invalid=[entry['evidence'] for entry in rejected]
                pending['evidence']=[fact for fact in evidence if fact not in invalid]
                pending['_rejected_evidence']=rejected
                for fact in invalid:
                    if any(f['field_path']==fact['field_path'] and f['result']=='source_supported'
                           for f in pending['evidence']):
                        continue
                    tokens=_field_path_tokens(fact['field_path'])
                    container=pending['data']
                    try:
                        for part in tokens[:-1]:container=container[part]
                        if isinstance(container,dict):container.pop(tokens[-1],None)
                        elif isinstance(container,list):container[tokens[-1]]=None
                    except (KeyError,IndexError,TypeError):pass
                key=candidate_id or (planner.candidate_key(conn,rid,record) if planner.enabled(conn,rid) else hashlib.sha256(json.dumps(record,sort_keys=True).encode()).hexdigest())
                conn.execute("INSERT INTO runner_candidates VALUES(?,?,?,?) ON CONFLICT(research_id,candidate_key) DO UPDATE SET payload=excluded.payload,reason=excluded.reason",
                    (rid,key,json.dumps(pending,ensure_ascii=False),'insufficient_evidence_or_required_fields'))
                store.event(conn,rid,'runner_evidence_rejected',{'work_id':item['id'],'record_index':index,
                    'candidate_id':key,'proposal':copy.deepcopy(record),'rejected':rejected})
                runner_sources.candidate_queries(conn,rid,key,pending,status['plan']['required_fields'],store.add_work)
                continue
            if record.get('existing_record_id') and identity_decision in ("different_entity", "uncertain"):
                # Same override as above, for a link offered directly against
                # an already-saved record rather than via a candidate_id.
                store.event(conn, rid, "runner_identity_decision", {
                    "existing_record_id": record['existing_record_id'], "identity_decision": identity_decision,
                    "identity_reasoning": record.get("identity_reasoning"),
                    "outcome": "kept_separate" if identity_decision == "different_entity" else "left_for_review"})
                if identity_decision == "uncertain":
                    forced_duplicate_reason = "possible_duplicate:identity_requires_disambiguation"
                disputed_record_id = record['existing_record_id']
                record = dict(record)
                del record['existing_record_id']
            from app.record_enrichment import find_existing, enrich
            existing_id = find_existing(conn,rid,record) if record.get('matches_task') is True else None
            if existing_id == disputed_record_id:
                # The model already disputed this exact object; find_existing
                # must not silently resurrect the very link it rejected.
                existing_id = None
            from app.runner_identity import same_target_candidate
            category_id = record.get('category_id')
            category = None
            if status.get('categories'):
                category = next((c for c in status['categories'] if c['id']==category_id),None)
                if category is None:
                    raise ValueError('Object category is missing or unknown')
            duplicate_reason = forced_duplicate_reason
            if duplicate_reason is None:
                duplicate_reason = None if record.get("matches_task") is True else "object_does_not_match_task"
                if category is not None and category['confirmed'] >= category['target'] and not existing_id:
                    duplicate_reason = 'category_quota_filled'
                for previous in ([] if existing_id else conn.execute("SELECT id,data_json,record_type FROM extracted_records WHERE research_id=?", (rid,))):
                    if previous['id'] == disputed_record_id:
                        # Same reasoning as above: do not let the generic
                        # cross-record duplicate scan rediscover a match with
                        # the exact object the model already disputed.
                        continue
                    previous_data = json.loads(previous["data_json"])
                    if not same_target_candidate(record["data"], previous_data):
                        continue
                    duplicate_reason = "possible_duplicate:identity_requires_disambiguation"
                    break
            if existing_id and not duplicate_reason:
                saved = enrich(conn,rid,existing_id,record,evidence,f"page:{item['id']}:{index}")
                if category_id:
                    conn.execute('INSERT OR IGNORE INTO runner_record_categories VALUES(?,?,?)',(rid,existing_id,category_id))
                store.event(conn,rid,'runner_record_enriched',{**saved,
                    'decision':record.get('decision'),'decision_reasoning':record.get('decision_reasoning'),
                    'identity_decision':record.get('identity_decision'),'identity_reasoning':record.get('identity_reasoning')})
                if candidate_id and saved['review_status']=='verified':
                    conn.execute("UPDATE runner_candidates SET reason='promoted' WHERE research_id=? AND candidate_key=?",(rid,candidate_id))
                elif saved['review_status']!='verified':
                    key=candidate_id or 'recheck:'+existing_id
                    pending={**record,'existing_record_id':existing_id}
                    pending['data']=json.loads(conn.execute('SELECT data_json FROM extracted_records WHERE id=?',(existing_id,)).fetchone()[0])
                    conn.execute("INSERT INTO runner_candidates VALUES(?,?,?,?) ON CONFLICT(research_id,candidate_key) DO UPDATE SET payload=excluded.payload,reason=excluded.reason",(rid,key,json.dumps(pending,ensure_ascii=False),'insufficient_evidence_or_required_fields'))
                    runner_sources.candidate_queries(conn,rid,key,pending,status['plan']['required_fields'],store.add_work)
            elif duplicate_reason:
                candidate_key = hashlib.sha256(json.dumps(record, sort_keys=True).encode()).hexdigest()
                conn.execute("INSERT OR IGNORE INTO runner_candidates VALUES(?,?,?,?)", (rid, candidate_key, json.dumps(record), duplicate_reason))
                store.event(conn, rid, "runner_duplicate_candidate", {"reason": duplicate_reason,
                    "decision": record.get("decision"), "decision_reasoning": record.get("decision_reasoning")})
            else:
                # Each object is a separate checkpoint and transaction.
                conn.execute("SAVEPOINT runner_candidate")
                save_started = time.monotonic()
                saved = store.atomic_save(rid, f"page:{item['id']}:{index}", record, evidence, connection=conn)
                from app.object_quality import evaluate_object
                quality=evaluate_object(conn,saved['record_id'])
                saved['review_status']=quality['review_status']
                phone_checks=quality['phone_checks']
                record['_phone_checks']=phone_checks
                if saved["review_status"] != "verified":
                    conn.execute("ROLLBACK TO runner_candidate")
                    candidate_key = candidate_id or (planner.candidate_key(conn,rid,record) if planner.enabled(conn,rid) else hashlib.sha256(json.dumps(record, sort_keys=True).encode()).hexdigest())
                    conn.execute("INSERT INTO runner_candidates VALUES(?,?,?,?) ON CONFLICT(research_id,candidate_key) DO UPDATE SET payload=excluded.payload", (rid, candidate_key, json.dumps(record), "insufficient_evidence_or_required_fields"))
                    if any(not check['direct'] for check in phone_checks.values()):
                        store.event(conn,rid,'runner_phone_requires_review',{'candidate_id':candidate_key,'checks':phone_checks})
                    runner_sources.candidate_queries(conn, rid, candidate_key, record, status['plan']['required_fields'], store.add_work)
                else:
                    if category_id:
                        conn.execute('INSERT OR IGNORE INTO runner_record_categories VALUES(?,?,?)',(rid,saved['record_id'],category_id))
                    store.event(conn, rid, "runner_record_saved", {**saved, "duration_ms": round((time.monotonic()-save_started)*1000),
                        "decision": record.get("decision"), "decision_reasoning": record.get("decision_reasoning")})
                    if candidate_id:
                        conn.execute("UPDATE runner_candidates SET reason='promoted' WHERE research_id=? AND candidate_key=?", (rid,candidate_id))
                conn.execute("RELEASE runner_candidate")
        checkpoint["index"] = index+1
        conn.execute("UPDATE runner_work SET status='analyzed',result_json=? WHERE id=?", (json.dumps(checkpoint, ensure_ascii=False), item["id"]))
        conn.execute("UPDATE research_runners SET failures=0 WHERE research_id=?", (rid,))


def _carry_forward_evidence(old_evidence, already_covered_pairs, merged_data):
    """Old evidence still proves what it always proved; it must never be
    replayed as if it supports a value the merge has since superseded.

    A fact whose claimed value still matches the merged record is carried
    forward unchanged. One whose value was superseded (e.g. a head-office
    phone replaced by the branch's own) is only kept if that exact value
    survives as a confirmed name alias, re-pointed at the alias it supports;
    otherwise it is dropped rather than misrepresented as current evidence.
    """
    from app.entity_dedup import remap_name_variant_field_path
    from app.fact_verification import _resolve_field_path
    carried = []
    for fact in old_evidence:
        if (fact["field_path"], fact["source_url"]) in already_covered_pairs:
            continue
        remapped = remap_name_variant_field_path(fact, merged_data)
        if remapped["field_path"] != fact["field_path"]:
            carried.append(remapped)
            continue
        try:
            current_value = _resolve_field_path(merged_data, fact["field_path"])
        except ValueError:
            current_value = None
        if current_value == fact.get("value"):
            carried.append(fact)
    return carried


def _merge_data(previous, current):
    if isinstance(previous, dict) and isinstance(current, dict):
        result = {key: _merge_data(previous[key], current[key]) if key in previous and key in current
                else current[key] if key in current else previous[key] for key in previous.keys()|current.keys()}
        for key in ('contact_proofs',):
            if isinstance(previous.get(key),list) and isinstance(current.get(key),list):
                unique={json.dumps(value,sort_keys=True,ensure_ascii=False):value for value in previous[key]+current[key]}
                result[key]=list(unique.values())
        return result
    return current


def _completion_message(task, rid, status, count):
    import re
    reasons={
        'target_reached':('Достигнута цель по подтверждённым уникальным объектам','Target reached'),
        'search_budget_exhausted_queue_drained':('Поисковый бюджет исчерпан; вся доступная очередь обработана','Search budget exhausted; available queue drained'),
        'no_unprocessed_sources_or_queries':('Не осталось доступных источников и запросов','No available sources or queries remain'),
        'reads':('Исчерпан лимит чтений страниц','Page-read budget exhausted'),
        'attempts':('Исчерпан лимит сетевых попыток','Network-attempt budget exhausted'),
        'analysis':('Исчерпан лимит обращений к модели','Model-call budget exhausted'),
        'seconds':('Достигнут явно установленный срок исследования','Explicit research deadline reached'),
        'consecutive_source_failures':('Повторяющиеся ошибки источников без успешного чтения; требуется диагностика','Repeated source failures; diagnosis required'),
        'disk_space_critical':('Критически мало места на диске','Critically low disk space'),
        'user_cancel':('Остановлено пользователем','Stopped by user'),
    }
    ru=bool(re.search('[А-Яа-яЁё]',task))
    reason=reasons.get(status.get('reason'),(str(status.get('reason') or status['status']).replace('_',' '),)*2)[0 if ru else 1]
    detail = ''
    try:
        from app.runner_identity import unique_verified_records
        qualities = {q['record_id']: q for q in status.get('object_quality', [])}
        with store.connect() as conn:
            detail = completion_detail(status.get('plan'), unique_verified_records(conn, rid, qualities=qualities), ru)
    except Exception:
        detail = ''  # Never let a descriptive suffix block the final delivery.
    try:
        with store.connect() as conn:
            dropped = conn.execute("SELECT count(*) FROM runner_candidates WHERE research_id=? AND reason='abandoned_after_page_limit'", (rid,)).fetchone()[0]
        if dropped:
            detail += (f" Отсеяно кандидатов без найденных данных после {runner_sources.candidate_page_limit()} страниц: {dropped}." if ru else
                       f" Candidates dropped after {runner_sources.candidate_page_limit()} pages without the required data: {dropped}.")
    except Exception:
        pass
    if ru:
        return f"UDC {rid}. {reason}. Подтверждено для цели: {progress_text(status)}. Сохранено записей: {count}.{detail} Неподтверждённые поля отмечены в Excel."
    return f"UDC {rid}. {reason}. Unique confirmed objects: {progress_text(status)}; saved records: {count}.{detail} Unverified fields are marked in the export."


def _finish(rid, token, status):
    from app.progress import get_research_progress
    from app.record_quality import audit_research_records
    from app.fact_verification import build_verification_report
    from openpyxl import load_workbook
    progress = get_research_progress(rid)
    audit = audit_research_records(rid)
    verification = build_verification_report(rid)
    status = store.state(rid)
    if status["status"] not in store.TERMINAL:
        return  # Reopened while final-report checks were in progress.
    if status["status"] == "completed" and not target_reached(status):
        with store.connect() as conn:
            store.fence(conn,rid,token)
            store.set_status(conn,rid,"blocked","evidence_changed_before_final_report")
        status = store.state(rid)
    with store.connect() as conn:
        row = store.fence(conn, rid, token)
        count = conn.execute("SELECT count(*) FROM extracted_records WHERE research_id=?", (rid,)).fetchone()[0]
        artifact_id = row["artifact_id"]
        task=conn.execute('SELECT task FROM researches WHERE id=?',(rid,)).fetchone()[0]
    if count and not artifact_id:
        artifact = create_export_artifact(rid, "xlsx")
        artifact_id = artifact["artifact_id"]
        path = Path(get_artifact(rid, artifact_id)["path"])
        workbook = load_workbook(path, read_only=True, data_only=False)
        try:
            if sum(1 for _ in workbook.active.iter_rows())-1 != count:
                raise RuntimeError("Export row count mismatch")
        finally:
            workbook.close()
        with store.connect() as conn:
            current = store.fence(conn, rid, token)
            if current["generation"] != status["generation"] or current["status"] != status["status"]:
                return
            conn.execute("UPDATE research_runners SET artifact_id=? WHERE research_id=?", (artifact_id, rid))
    if status["target_channel"]:
        path = Path(get_artifact(rid, artifact_id)["path"]) if artifact_id else None
        already_delivered = artifact_id and get_artifact(rid, artifact_id)["status"] == "delivered"
        if not already_delivered:
            with store.connect() as conn:
                current=store.fence(conn,rid,token)
                if current['generation']!=status['generation'] or current['status']!=status['status']:
                    return
            snapshot_at=datetime.now(UTC).isoformat(timespec='seconds')
            message=_completion_message(task,rid,status,count)+f"\nStatus snapshot: {snapshot_at}; generation {status['generation']}."
            hermes.send(status["target_channel"], message, path, research_id=rid, artifact_id=artifact_id)
            if artifact_id:
                confirm_artifact_delivered(rid, artifact_id)
    with store.connect() as conn:
        current = store.fence(conn, rid, token)
        if current["generation"] != status["generation"] or current["status"] != status["status"]:
            return  # Delivery of an older final report cannot finish a reopened run.
        conn.execute("UPDATE research_runners SET notified=1,failures=0 WHERE research_id=?", (rid,))
        store.event(conn, rid, "runner_finished", {"status": status["status"], "records": count, "verified": status["verified"], "artifact_id": artifact_id,
                    "audit_warnings": audit.get("warning_count"), "verification": {k:v for k,v in verification.items() if isinstance(v,int)}, "progress_checked": bool(progress)})


def _category_work(conn, rid, status):
    """Fair effort across unsatisfied quotas, including searches before all pages.

    Network attempts are durable, so pause/restart cannot reset fairness.
    """
    choices = []
    for index, category in enumerate(status.get('categories', [])):
        if category['confirmed'] >= category['target']:continue
        rows = conn.execute("SELECT * FROM runner_work WHERE research_id=? AND status='pending' AND next_at<=? AND json_extract(payload,'$.category_id')=? ORDER BY rowid", (rid,time.time(),category['id'])).fetchall()
        cooldowns = {r['domain']:r['next_at'] for r in conn.execute('SELECT domain,next_at FROM runner_domains WHERE research_id=?',(rid,))}
        rows = [r for r in rows if r['kind']!='page' or cooldowns.get(urlsplit(json.loads(r['payload'])['url']).hostname,0)<=time.time()]
        if not rows:continue
        effort = conn.execute("SELECT coalesce(sum(attempts),0) FROM runner_work WHERE research_id=? AND json_extract(payload,'$.category_id')=?", (rid,category['id'])).fetchone()[0]
        choices.append((effort/category['target'],index,rows))
    if not choices:return None
    rows = min(choices,key=lambda item:item[:2])[2]
    return runner_sources.select_work(conn, rid, rows, status['limits']['concurrency'])


def step(rid):
    """Execute at most one durable unit. Safe on duplicate delivery or expired RQ job."""
    token = store.claim(rid, LEASE_SECONDS)
    if not token:
        return {"status": "busy_or_inactive"}
    phase, work_id = 'initialization', None
    try:
        from rq import get_current_job
        job = get_current_job()
        with store.connect() as conn:
            store.fence(conn,rid,token)
            store.event(conn,rid,"runner_checkpoint_started",{"job_id":job.id if job else None,"queue":job.origin if job else None})
        status = store.state(rid)
        # A worker can die after saving the last (possibly target-reaching)
        # object but before page finalization. Drain that durable checkpoint
        # before terminal/target/deadline admission; it consumes no new budget.
        with store.connect() as conn:
            pending_finalization=conn.execute("SELECT id FROM runner_work WHERE research_id=? AND status='analyzed' AND json_extract(result_json,'$.index')>=json_array_length(result_json,'$.analysis.records') ORDER BY rowid LIMIT 1",(rid,)).fetchone()
        if pending_finalization:
            phase,work_id='finalize',pending_finalization['id']
            _finalize_analysis(rid,token,work_id)
            return store.state(rid)
        if status["status"] in store.TERMINAL:
            _finish(rid, token, status)
            return store.state(rid)
        from app.disk_guard import ensure_long_job_capacity, DiskSpaceCriticalError
        try:
            ensure_long_job_capacity()
        except DiskSpaceCriticalError:
            with store.connect() as conn:
                store.fence(conn,rid,token)
                store.set_status(conn,rid,'blocked','disk_space_critical')
            return store.state(rid)
        # State the mandatory/optional reading once, right after planning, so the
        # user can object before budget is spent. Best effort: a failed send must
        # never block the research, and it is attempted only once.
        plan = status.get("plan") or {}
        # Only plans created with this feature carry plan_notified=False; plans of
        # researches already in flight (no key) are never messaged retroactively.
        if status["target_channel"] and plan.get("required_fields") and plan.get("plan_notified") is False:
            with store.connect() as conn:
                store.fence(conn,rid,token)
                plan["plan_notified"] = True
                conn.execute("UPDATE research_runners SET plan_json=? WHERE research_id=?",(json.dumps(plan),rid))
                task_text = conn.execute("SELECT task FROM researches WHERE id=?",(rid,)).fetchone()[0]
            try:
                hermes.send(status["target_channel"], plan_summary_text(
                    rid, plan, bool(re.search('[А-Яа-яЁё]', task_text))))
            except Exception:
                pass
            return store.state(rid)
        # A notification can wait for a bridge up to its own timeout. Do not
        # combine it with a model turn in the same 300-second RQ job.
        if status["target_channel"] and status["verified"]//25 > status["last_progress"]//25:
            hermes.send(status["target_channel"],f"UDC {rid}: {progress_text(status)} confirmed.")
            with store.connect() as conn:
                store.fence(conn,rid,token)
                conn.execute("UPDATE research_runners SET last_progress=? WHERE research_id=?",(status["verified"],rid))
            return store.state(rid)
        with store.connect() as conn:
            task = conn.execute("SELECT task FROM researches WHERE id=?", (rid,)).fetchone()[0]
            admitted = store.reserve(conn, rid, token)
            if target_reached(status):
                store.set_status(conn, rid, "completed", "target_reached")
                return {"status": "completed"}
        if not admitted:
            return store.state(rid)
        if not (status['plan'] or {}).get('required_fields'):
            phase='plan'
            _plan(rid, token, task, status)
        else:
            with store.connect() as conn:
                store.fence(conn, rid, token)
                store.skip_budget_searches(conn, rid)
                runner_sources.diversify(conn, rid, status.get('categories'), store.add_work)
                for dropped in runner_sources.abandon_exhausted_candidates(conn, rid):
                    store.event(conn, rid, 'runner_candidate_abandoned',
                                {'candidate_id': dropped, 'page_limit': runner_sources.candidate_page_limit()})
                analyzed = conn.execute("SELECT * FROM runner_work WHERE research_id=? AND status='analyzed' ORDER BY rowid LIMIT 1", (rid,)).fetchone()
                read = conn.execute("SELECT * FROM runner_work WHERE research_id=? AND status='read' ORDER BY rowid LIMIT 1", (rid,)).fetchone()
                pages = conn.execute("SELECT * FROM runner_work WHERE research_id=? AND kind='page' AND status='pending' AND next_at<=? ORDER BY rowid LIMIT ?", (rid, time.time(), status["limits"]["concurrency"]*5)).fetchall()
                queries = conn.execute("SELECT * FROM runner_work WHERE research_id=? AND kind='search' AND status='pending' AND next_at<=? ORDER BY rowid LIMIT ?", (rid, time.time(), status["limits"]["concurrency"])).fetchall()
                remaining = conn.execute("SELECT count(*) FROM runner_work WHERE research_id=? AND status IN ('pending','running','read','analyzed')", (rid,)).fetchone()[0]
                if not status.get('categories'):
                    pending = conn.execute("SELECT * FROM runner_work WHERE research_id=? AND status='pending' AND next_at<=? ORDER BY rowid", (rid,time.time())).fetchall()
                    cooldowns = {r['domain']: r['next_at'] for r in conn.execute('SELECT domain,next_at FROM runner_domains WHERE research_id=?', (rid,))}
                    pending = [r for r in pending if r['kind'] != 'page' or cooldowns.get(urlsplit(json.loads(r['payload'])['url']).hostname, 0) <= time.time()]
                    pages, queries = runner_sources.select_work(conn, rid, pending, status['limits']['concurrency'])
                if status.get('categories') and not planner.enabled(conn,rid):
                    selected = _category_work(conn,rid,status)
                    if selected:
                        pages,queries = selected
                    else:
                        pages,queries = [],[]
                        # Unassigned legacy work can still supply relevant pages.
                        legacy = conn.execute("SELECT * FROM runner_work WHERE research_id=? AND status='pending' AND next_at<=? AND json_extract(payload,'$.category_id') IS NULL ORDER BY rowid",(rid,time.time())).fetchall()
                        pages, queries = runner_sources.select_work(conn, rid, legacy, status['limits']['concurrency'])
                    eligible = [c['id'] for c in status['categories'] if c['confirmed']<c['target']]
                    waiting = conn.execute("SELECT payload FROM runner_work WHERE research_id=? AND status IN ('pending','running','read','analyzed')",(rid,)).fetchall()
                    remaining = sum(json.loads(r['payload']).get('category_id') in [None,*eligible] for r in waiting)
                if planner.enabled(conn,rid) and not analyzed and not read:
                    pending = conn.execute("SELECT * FROM runner_work WHERE research_id=? AND status='pending' AND next_at<=? ORDER BY rowid", (rid,time.time())).fetchall()
                    cooldowns = {r['domain']:r['next_at'] for r in conn.execute('SELECT domain,next_at FROM runner_domains WHERE research_id=?',(rid,))}
                    pending = [r for r in pending if r['kind']!='page' or cooldowns.get(urlsplit(json.loads(r['payload'])['url']).hostname,0)<=time.time()]
                    pages,queries = planner.select(conn,rid,pending,status['limits']['concurrency'],status.get('categories',[]),qualities=status.get('object_quality'))
                    eligible = [c['id'] for c in status.get('categories',[]) if c['confirmed']<c['target']]
                    waiting = conn.execute("SELECT payload FROM runner_work WHERE research_id=? AND status IN ('pending','running','read','analyzed')",(rid,)).fetchall()
                    remaining = sum(not status.get('categories') or json.loads(r['payload']).get('category_id') in [None,*eligible] for r in waiting)
            if analyzed:
                phase,work_id='commit',analyzed['id']
                _commit_analysis(rid, token, analyzed, status)
            elif read:
                phase,work_id='analysis',read['id']
                try:
                    _analyze(rid, token, read, task, status)
                except ValueError as error:
                    # Invalid/exhausted model responses affect this page only.
                    # Keep its durable model turns/snapshot for later inspection.
                    with store.connect() as conn:
                        store.fence(conn,rid,token)
                        conn.execute("UPDATE runner_work SET status='failed',error=? WHERE id=?",(str(error)[:1000],read['id']))
                        store.event(conn,rid,'runner_page_requires_review',{'work_id':read['id'],'error':str(error)[:1000]})
            elif pages:
                phase='read'
                _read(rid, token, pages, status["limits"]["concurrency"])
            elif queries:
                phase='search'
                with ThreadPoolExecutor(max_workers=len(queries)) as pool:
                    list(pool.map(lambda query: _search(rid, token, query), queries))
            elif not remaining:
                with store.connect() as conn:
                    store.fence(conn, rid, token)
                    reason = 'search_budget_exhausted_queue_drained' if status['used'].get('searches',0) >= status['limits']['searches'] else 'no_unprocessed_sources_or_queries'
                    store.set_status(conn, rid, "exhausted", reason)
    except Exception as error:
        if isinstance(error,PageFinalizationError):
            phase='finalize'
        with store.connect() as conn:
            row = store.fence(conn, rid, token)
            failures = row["failures"]+1
            conn.execute("UPDATE research_runners SET failures=?,next_at=? WHERE research_id=?", (failures, time.time()+min(300, 5*2**min(failures,6)), rid))
            import traceback
            frames=[{'file':Path(frame.filename).name,'function':frame.name,'line':frame.lineno}
                    for frame in traceback.extract_tb(error.__traceback__)]
            store.event(conn, rid, "runner_error", {"error": type(error).__name__, "attempt": failures,
                'phase':phase,'work_id':work_id,'traceback':frames})
            if failures >= MAX_ATTEMPTS and row["status"] == "running":
                store.set_status(conn, rid, "blocked", "analysis_or_runtime_error_requires_review")
                conn.execute("UPDATE research_runners SET failures=0 WHERE research_id=?",(rid,))
            elif failures >= MAX_ATTEMPTS and row["status"] in store.TERMINAL:
                conn.execute("UPDATE research_runners SET notified=1 WHERE research_id=?",(rid,))
                store.event(conn,rid,"runner_delivery_or_export_failed",{"artifact_retained":True,"manual_retry_required":True})
        raise
    finally:
        with store.connect() as conn:
            conn.execute("UPDATE research_runners SET owner=NULL,lease_until=0 WHERE research_id=? AND owner=?", (rid, token))
    return store.state(rid)


CHAIN_SECONDS = 90  # No new step after this: 90 + a 180 s model turn stays under the 300 s RQ timeout.


def step_chain(rid):
    """Run consecutive durable steps in ONE job while there is immediate work.

    Each step is still a single fenced unit, but waiting for the next 10-second
    timer tick between a read, its analysis and its commit cost ~50 s of idle
    time per page (measured on research bea67e14: reads take ~1 s, the model
    ~57 s, yet a page took ~110 s). The chain stops on a terminal/paused state,
    a failure back-off, a busy lease, or when the time budget is spent."""
    started = time.monotonic()
    result = step(rid)
    while time.monotonic()-started < CHAIN_SECONDS and _more_immediate_work(result):
        result = step(rid)
    return result


def _more_immediate_work(result):
    return (isinstance(result, dict) and result.get("status") == "running"
            and not result.get("failures") and (result.get("next_at") or 0) <= time.time())


def dispatch():
    """Periodic reconciliation, including jobs lost between SQLite and Redis commits."""
    from app.queue import task_queue
    from rq.job import Job
    from rq.exceptions import NoSuchJobError
    from datetime import timedelta
    store.init()
    with store.connect() as conn:
        rows = conn.execute("""SELECT research_id FROM research_runners WHERE lease_until<? AND next_at<=?
           AND (status='running' OR (status IN ('completed','exhausted','limit_reached','cancelled','blocked') AND notified=0))""", (time.time(), time.time())).fetchall()
    enqueued = 0
    for row in rows:
        rid = row["research_id"]
        job_id = f"udc-runner-{rid}"
        try:
            job = Job.fetch(job_id, connection=task_queue.connection)
            job_status = job.get_status(refresh=True)
            if job_status in {"queued", "scheduled", "deferred"}:
                continue
            if job_status == "started":
                # A dead RQ worker may leave a started registry entry. Never
                # replace a job still inside its timeout plus lease grace.
                started = job.started_at
                if started is None or datetime.now(UTC)-started.replace(tzinfo=UTC) < timedelta(seconds=LEASE_SECONDS+60):
                    continue
            job.delete()
        except NoSuchJobError:
            pass
        # Timer invokes this module with -m, where step.__module__ is __main__.
        # A stable import path is required by RQ in that entry point as well.
        task_queue.enqueue("app.research_runner.step_chain", rid, job_id=job_id, job_timeout=300, result_ttl=0, failure_ttl=3600)
        enqueued += 1
    return {"enqueued": enqueued}


if __name__ == "__main__":
    print(json.dumps(dispatch()))
