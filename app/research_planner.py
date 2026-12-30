"""Durable, budget-aware work selection. Hints are never evidence or quota credit.

Versioned per plan: historical studies keep their old scheduling policy. This
module neither reserves budgets nor calls providers; the Runner remains the
sole owner of leases, transactions, network reservations and verification.
"""
from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from urllib.parse import urlsplit

VERSION = 1
UNSUPPORTED = {'.pdf', '.doc', '.docx', '.xls', '.xlsx', '.zip', '.jpg', '.png', '.mp4'}


def init(conn):
    conn.execute('''CREATE TABLE IF NOT EXISTS runner_planner_decisions (
        research_id TEXT NOT NULL REFERENCES research_runners(research_id),
        decision_key TEXT NOT NULL, reason TEXT NOT NULL, count INTEGER NOT NULL DEFAULT 1,
        detail TEXT NOT NULL, PRIMARY KEY(research_id,decision_key))''')


def plan(conn, rid):
    row = conn.execute('SELECT plan_json FROM research_runners WHERE research_id=?', (rid,)).fetchone()
    return json.loads(row[0] or '{}') if row else {}


def enabled(conn, rid):
    return plan(conn, rid).get('planner_version') == VERSION


def decision(conn, rid, key, reason, **detail):
    # Aggregate rejected proposals rather than appending an unbounded work queue.
    conn.execute('''INSERT INTO runner_planner_decisions VALUES(?,?,?,1,?)
        ON CONFLICT(research_id,decision_key) DO UPDATE SET
        reason=excluded.reason,count=count+1,detail=excluded.detail''',
        (rid, key, reason, json.dumps(detail, ensure_ascii=False)))


def normalized(value):
    value = unicodedata.normalize('NFKC', str(value)).casefold()
    return ' '.join(re.findall(r'[\w]+', value))


def identity_name(conn, rid, record):
    from app.runner_sources import candidate_name
    from app.fact_verification import _resolve_field_path
    name=candidate_name(record)
    if name:
        return name
    for path, role in plan(conn,rid).get('field_roles',{}).items():
        if role not in {'name','identity'}:
            continue
        try:
            value=_resolve_field_path(record.get('data',{}),path)
        except ValueError:
            continue
        if isinstance(value,(str,int)) and not isinstance(value,bool) and 1<=len(str(value))<=250:
            return str(value)
    return None


def candidate_key(conn, rid, record):
    """No name-only/phone-only merges. Same exact anchor, or same source + data.

    Evidence and record_type do not form an identity. Conflicting cities or
    addresses remain distinct. With no discriminator, retain separate candidates
    across websites rather than guessing that equally named branches are one.
    """
    from app.entity_dedup import entity_signature, ADDRESS_KEYS, IDENTIFIER_KEYS
    from app.runner_identity import _identity_fields
    data = record.get('data', {})
    signature = entity_signature(_identity_fields(data))
    anchors = sorted(signature['identifiers']) or sorted(signature['addresses'])
    # Preserve meaningful address/identifier punctuation (12/3 != 12-3).
    location={}
    def discriminators(value,path='data'):
        if isinstance(value,dict):
            for k,v in value.items():
                if str(k).lower() in ADDRESS_KEYS | IDENTIFIER_KEYS | {'city','region','branch_id'} and not isinstance(v,(dict,list)) and v is not None:
                    location[path+'.'+str(k)]=' '.join(unicodedata.normalize('NFKC',str(v)).casefold().split())
                elif isinstance(v,(dict,list)):
                    discriminators(v,path+'.'+str(k))
        elif isinstance(value,list):
            for i,v in enumerate(value): discriminators(v,path+f'[{i}]')
    discriminators(data)
    name=identity_name(conn,rid,record)
    identity = [normalized(name or ''), record.get('category_id'), anchors, location]
    if not name or not anchors:
        identity.append(data)  # Never collapse unrelated arbitrary schemas on one URL.
    if not anchors:
        identity.append(record.get('source_url'))
    return 'entity:' + hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()


def needs(conn, record, required):
    """Conservative planning inventory; never substitutes for object_quality.

    Missing/uncertain fields are worth searching. A quoted claim still needs the
    real quality gate (including phone ownership and source independence).
    """
    from app.fact_verification import _resolve_field_path, _normalized_quote
    result = {}
    for path in required:
        try:
            value = _resolve_field_path(record.get('data', {}), path)
        except ValueError:
            value = None
        if value in (None, '', [], {}):
            result[path] = 'missing'
            continue
        supported = False
        for fact in record.get('evidence', []):
            if fact.get('field_path') != path or fact.get('value') != value:
                continue
            snapshot = conn.execute('SELECT text,content_hash FROM page_snapshots WHERE normalized_url=?',
                                    (fact.get('source_url'),)).fetchone()
            quote = _normalized_quote(fact.get('excerpt', ''))
            if (snapshot and record.get('_source_hashes', {}).get(fact.get('source_url')) == snapshot['content_hash']
                and quote and quote in _normalized_quote(snapshot['text'])
                and fact.get('result') == 'source_supported' and not fact.get('doubt_reason')
                and not fact.get('potentially_outdated')
                and all(fact.get(k) is True for k in ('source_accessible', 'source_readable', 'subject_match', 'field_match'))):
                supported = True
        if not supported or record.get('_phone_checks', {}).get(path, {}).get('direct') is False:
            result[path] = 'verification'
    return result


def intent_key(payload):
    purpose = payload.get('purpose', 'discovery')
    # Word order/typographic variations do not create a new intent. Preserve
    # punctuation in query tokens: site: and exact-phrase constraints matter.
    tokens = sorted(set(unicodedata.normalize('NFKC', payload['query']).casefold().split()))
    # Once tied to an entity and required fields, rewriting the same request
    # doesn't justify a new search. Different source classes can corroborate it.
    semantic = [] if payload.get('candidate_id') and payload.get('fields') else tokens
    intent = [purpose, payload.get('candidate_id'), payload.get('category_id'),
              sorted(payload.get('fields', [])), payload.get('source_class', 'model'), semantic]
    return 'intent:' + hashlib.sha256(json.dumps(intent, sort_keys=True).encode()).hexdigest()


def admission(conn, rid, kind, key, payload):
    if not enabled(conn, rid):
        return key, payload
    payload = dict(payload)
    payload.setdefault('purpose', 'field_completion' if payload.get('candidate_id') else 'discovery')
    if kind == 'search':
        row = conn.execute('SELECT used_json,limits_json FROM research_runners WHERE research_id=?', (rid,)).fetchone()
        if json.loads(row['used_json']).get('searches', 0) >= json.loads(row['limits_json'])['searches']:
            decision(conn, rid, 'search_budget_exhausted', 'search_budget_exhausted', purpose=payload['purpose'])
            return None
        key = intent_key(payload)
    return key, payload


def followups(conn, rid, key, record, required, add_work):
    name = identity_name(conn,rid,record)
    fields = needs(conn, record, required)
    if not name or not fields or not record.get('matches_task'):
        return 0
    purpose = 'field_completion' if 'missing' in fields.values() else 'verification'
    location = ' '.join(str(record['data'][p]) for p in ('city', 'region', 'address')
                        if isinstance(record['data'].get(p), str))[:160]
    # One attempt per distinct field group/source class, not per model wording.
    # Distinct sources remain possible for verification; queries are never facts.
    contract=plan(conn,rid)
    labels = ' '.join(contract.get('field_labels',{}).get(path,path.removeprefix('data.')) for path in fields)
    registry = 'справочник реестр ' if re.search('[А-Яа-яЁё]',name+' '+labels) else 'registry directory '
    count = 0
    for source_class, suffix in (('direct', labels), ('independent', registry + labels)):
        query = f'"{name}" {location} {suffix}'.strip()[:500]
        count += add_work(conn, rid, 'search', query, {'query': query, 'candidate_id': key,
            'category_id': record.get('category_id'), 'purpose': purpose, 'fields': sorted(fields),
            'source_class': source_class, 'confirmed_fields': len(required)-len(fields),
            'required_count': len(required)})
    return count


def source_history(conn,rid):
    """One event pass per scheduling transaction, not one pass per queued URL."""
    from app.runner_sources import domain
    failures={}; latest={}
    for event in conn.execute("SELECT event_type,payload FROM events WHERE research_id=? AND event_type IN ('page_error','page_read') ORDER BY id",(rid,)):
        p=json.loads(event['payload']); url=p.get('url')
        if not url: continue
        host=domain(url); failed=event['event_type']=='page_error'; latest[url]=failed
        streak=failures.setdefault(host,set())
        if not failed: streak.clear()
        elif p.get('error') in {'access_challenge','insufficient_content'}: streak.add(url)
    counts={}
    for url,failed in latest.items():
        totals=counts.setdefault(domain(url),[0,0]); totals[0 if failed else 1]+=1
    return {'challenge_hosts':{h for h,urls in failures.items() if len(urls)>=3},
            'degraded':{h for h,(bad,good) in counts.items() if bad>=3 and bad>good}}


def skip_reason(conn, rid, payload, *, history=None):
    from app.runner_sources import domain
    url = payload['url']
    suffix = urlsplit(url).path.lower().rstrip('/').rsplit('/', 1)[-1]
    if any(suffix.endswith(ext) for ext in UNSUPPORTED):
        return 'unsupported_format'
    mime = payload.get('content_type', '').split(';')[0].lower()
    if mime and mime not in {'text/html', 'application/xhtml+xml', 'text/plain'}:
        return 'unsupported_format'
    # Only known unreadable/challenge pages justify an early skip. Network,
    # SQLite, bridge and programming failures must retain their real diagnostics.
    history=source_history(conn,rid) if history is None else history
    if domain(url) in history['challenge_hosts']:
        return 'repeated_source_failures'
    return None


def _finalized_contexts(conn,rid):
    seen=set()
    for row in conn.execute("""SELECT payload,json_extract(result_json,'$.content_hash') hash,
        coalesce(json_extract(result_json,'$.plan_revision'),0) revision FROM runner_work
        WHERE research_id=? AND kind='page' AND status='done'
        AND json_extract(result_json,'$.finalized')=1""",(rid,)):
        p=json.loads(row['payload'])
        seen.add((row['hash'],row['revision'],p.get('candidate_id'),p.get('category_id'),tuple(sorted(p.get('fields',[])))))
    return seen


def duplicate_analysis(conn, rid, item, snapshot, plan, *, finalized=None):
    """Exact content and intent only. Different candidate/field contexts survive.

    No synthetic evidence for the duplicate URL is created. A redirect/content
    copy cannot supply a second independent corroboration.
    """
    source = json.loads(item['payload'])
    context=(snapshot['content_hash'],plan.get('revision',0),source.get('candidate_id'),
             source.get('category_id'),tuple(sorted(source.get('fields',[]))))
    return context in (_finalized_contexts(conn,rid) if finalized is None else finalized)


def select(conn, rid, rows, concurrency, categories=(), *, qualities=None):
    """Dynamic reserve = ready candidate work needed by the remaining quotas.

    Reserve only executable completion/verification intents, capped by remaining
    budget and category deficit; release it immediately when that work drains.
    No fixed percentage and no increase of the authoritative budget.
    """
    from app.runner_sources import domain, restricted_to_bad_host
    row = conn.execute('SELECT used_json,limits_json FROM research_runners WHERE research_id=?', (rid,)).fetchone()
    remaining = max(0, json.loads(row['limits_json'])['searches']-json.loads(row['used_json']).get('searches', 0))
    deficit = {c['id']: max(0, c['target']-c['confirmed']) for c in categories}
    contract=plan(conn,rid)
    finalized=_finalized_contexts(conn,rid)
    history=source_history(conn,rid)
    existing_decisions={r['decision_key']:(r['reason'],r['detail']) for r in conn.execute(
        'SELECT decision_key,reason,detail FROM runner_planner_decisions WHERE research_id=?',(rid,))}
    urls=json.dumps([json.loads(r['payload'])['url'] for r in rows if r['kind']=='page'])
    cache={}
    for snapshot in conn.execute('''SELECT normalized_url,final_url,content_hash FROM page_snapshots
        WHERE normalized_url IN (SELECT value FROM json_each(?)) OR final_url IN (SELECT value FROM json_each(?))''',(urls,urls)):
        for url in {snapshot['normalized_url'],snapshot['final_url']}:
            if url in cache and (cache[url] is None or cache[url]['content_hash']!=snapshot['content_hash']):
                cache[url]=None  # Conflicting aliases are not safe cache hits.
            else: cache[url]=snapshot
    good, followups_by_category = [], {}
    fulfilled = {}
    for item in rows:
        p = json.loads(item['payload'])
        if p.get('category_id') in deficit and not deficit[p['category_id']]:
            continue
        candidate_id=p.get('candidate_id')
        if candidate_id and candidate_id not in fulfilled:
            candidate=conn.execute('SELECT payload,reason FROM runner_candidates WHERE research_id=? AND candidate_key=?',(rid,candidate_id)).fetchone()
            fulfilled[candidate_id]=False
            if candidate and candidate['reason']=='promoted':
                from app.record_enrichment import find_existing
                from app.object_quality import evaluate_object
                candidate_record=json.loads(candidate['payload'])
                record_id=find_existing(conn,rid,candidate_record)
                fulfilled[candidate_id]=bool(record_id and evaluate_object(conn,record_id)['target_eligible'])
        if candidate_id and fulfilled[candidate_id]:
            conn.execute("UPDATE runner_work SET status='skipped_policy',error='candidate_already_confirmed' WHERE id=?",(item['id'],))
            decision(conn,rid,item['id'],'candidate_already_confirmed',candidate_id=candidate_id)
            continue
        if item['kind'] == 'page':
            reason = skip_reason(conn, rid, p,history=history)
            if not reason:
                # Known redirect targets and already cached aliases can avoid
                # the network entirely, but only with the same analysis intent.
                cached=cache.get(p['url'])
                if cached and duplicate_analysis(conn,rid,item,cached,contract,finalized=finalized):
                    reason='duplicate_cached_content_context'
            if reason:
                conn.execute("UPDATE runner_work SET status='skipped_policy',error=? WHERE id=?", (reason, item['id']))
                decision(conn, rid, item['id'], reason, url=p['url'])
                continue
        elif p.get('purpose') in {'field_completion', 'verification'}:
            followups_by_category.setdefault(p.get('category_id'), set()).add(p.get('candidate_id') or item['id'])
        good.append((item, p))
    reserved = min(remaining, sum(min(len(ids), deficit.get(category, len(ids)))
                                  for category, ids in followups_by_category.items()))
    bad = history['degraded']
    # Observed useful-page yield is a bounded prior, not an official-domain rule.
    outcomes = {}
    for work in conn.execute("SELECT payload,coalesce(json_array_length(result_json,'$.analysis.records'),0) useful FROM runner_work WHERE research_id=? AND kind='page' AND status IN ('done','failed')", (rid,)):
        p = json.loads(work['payload']); host = domain(p['url'])
        total, useful = outcomes.get(host, (0, 0))
        outcomes[host] = (total+1, useful+bool(work['useful']))
    effort = {}
    searches_by_category = {}
    for work in conn.execute('SELECT payload,attempts FROM runner_work WHERE research_id=?', (rid,)):
        category = json.loads(work['payload']).get('category_id')
        effort[category] = effort.get(category, 0)+work['attempts']
    for work in conn.execute("SELECT payload,attempts FROM runner_work WHERE research_id=? AND kind='search'", (rid,)):
        category=json.loads(work['payload']).get('category_id')
        searches_by_category[category]=searches_by_category.get(category,0)+work['attempts']
    from app.object_quality import evaluate_object
    qualities={q['record_id']:q for q in qualities} if qualities is not None else None
    confirmed_hosts = {}
    for record in conn.execute('SELECT id,source_url FROM extracted_records WHERE research_id=?',(rid,)):
        quality=qualities.get(record['id'],{}) if qualities is not None else evaluate_object(conn,record['id'])
        if quality.get('target_eligible'):
            host=domain(record['source_url'])
            confirmed_hosts[host]=confirmed_hosts.get(host,0)+1
    ranked = []
    for item, p in good:
        purpose = p.get('purpose', 'discovery')
        completion = purpose in {'field_completion', 'verification'}
        score = (80 if completion else 30) + (20 if item['kind'] == 'page' else 0)
        score += 10*p.get('confirmed_fields', 0)/max(1, p.get('required_count', 1))
        category = p.get('category_id')
        if deficit:
            score -= min(40, effort.get(category, 0)/max(1, deficit.get(category, 1)))
        if item['kind'] == 'search':
            if category in deficit and not searches_by_category.get(category):
                score += 100  # Seed every unsatisfied quota, not just category one.
            if restricted_to_bad_host(p['query'], bad): score -= 60
            if not completion and remaining <= reserved: score -= 100
        else:
            text = normalized(p.get('title', '')+' '+p.get('snippet', '')+' '+p['url'])
            score += min(15, 5*sum(normalized(f.removeprefix('data.')) in text for f in p.get('fields', [])))
            total, useful = outcomes.get(domain(p['url']), (0, 0))
            score += 5*(useful+1)/(total+2)+15*min(1,confirmed_hosts.get(domain(p['url']),0)/max(1,total))
        ranked.append((score, item))
    ranked.sort(key=lambda pair: -pair[0])  # Stable queue order breaks ties.
    if not ranked:
        return [], []
    score, first = ranked[0]
    for value, item in ranked[1:]:
        detail=json.dumps({'score':round(value,3),'reserved_searches':reserved},sort_keys=True)
        if existing_decisions.get(item['id'])==('deferred_lower_priority',detail):
            continue
        conn.execute('''INSERT INTO runner_planner_decisions VALUES(?,?,?,1,?)
            ON CONFLICT(research_id,decision_key) DO UPDATE SET
            reason=excluded.reason,detail=excluded.detail''',(rid,item['id'],'deferred_lower_priority',detail))
    decision(conn, rid, first['id'], 'selected', score=round(score, 3), reserved_searches=reserved,
             remaining_searches=remaining, purpose=json.loads(first['payload']).get('purpose', 'discovery'))
    selected = [item for value, item in ranked if item['kind'] == first['kind'] and value == score]
    return (selected[:concurrency], []) if first['kind'] == 'page' else ([], selected[:concurrency])
