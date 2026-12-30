"""Conservative, transactional enrichment of existing entities (never name-only merge)."""
import copy
import hashlib
import json
from uuid import uuid4

from app.entity_dedup import entity_signature
from app.runner_identity import _identity_fields, same_target_candidate
from app.fact_verification import save_fact_evidence, recompute_record_review_status, _resolve_field_path


def init(conn):
    conn.execute('''CREATE TABLE IF NOT EXISTS record_enrichment_history (
        id TEXT PRIMARY KEY, research_id TEXT NOT NULL, record_id TEXT NOT NULL,
        operation_id TEXT NOT NULL, before_json TEXT NOT NULL, after_json TEXT NOT NULL,
        proposed_json TEXT NOT NULL, evidence_json TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(research_id,operation_id))''')


def find_existing(conn, rid, record):
    """Exact identity plus an independent discriminator, or explicit unique identity."""
    data = record['data']
    signature = entity_signature(_identity_fields(data))
    compatible = []
    for row in conn.execute('SELECT * FROM extracted_records WHERE research_id=?', (rid,)):
        previous = json.loads(row['data_json'])
        other = entity_signature(_identity_fields(previous))
        # A literal name match is the common case; a shared, already-proven
        # branch/filial number is the other way `same_target_candidate` can
        # confirm identity despite the name text itself having changed.
        linked = (signature['names'] & other['names']) or (signature['branch_numbers'] & other['branch_numbers'])
        if not same_target_candidate(data, previous) or not linked:
            continue
        compatible.append((row, other))
    explicit = record.get('existing_record_id')
    matches = []
    for row, other in compatible:
        if explicit and explicit != row['id']:
            continue
        ids = {x for x in signature['identifiers'] & other['identifiers']
               if not x.startswith(('identifier:', 'external_id:'))}
        anchored = bool(ids or signature['addresses'] & other['addresses'])
        if anchored or (explicit == row['id'] and len(compatible) == 1):
            matches.append(row['id'])
    return matches[0] if len(matches) == 1 else None


def enrich(conn, rid, record_id, record, evidence, operation_id):
    """Fill only empty fields with validated facts; preserve conflicting populated values."""
    init(conn)
    payload = json.dumps([record_id, record, evidence], sort_keys=True, ensure_ascii=False)
    fingerprint = hashlib.sha256(payload.encode()).hexdigest()
    replay = conn.execute('SELECT fingerprint,response FROM runner_operations WHERE research_id=? AND operation_id=?', (rid, operation_id)).fetchone()
    if replay:
        if replay['fingerprint'] != fingerprint:
            raise ValueError('Enrichment operation was reused with different data')
        return json.loads(replay['response'])
    row = conn.execute('SELECT * FROM extracted_records WHERE id=? AND research_id=?', (record_id,rid)).fetchone()
    if row is None or find_existing(conn, rid, record) != record_id:
        raise ValueError('Existing entity identity is ambiguous or changed')
    before = json.loads(row['data_json'])
    merged = copy.deepcopy(before)
    supported = {fact['field_path']: fact for fact in evidence if fact['result'] == 'source_supported'}

    def fill(old, new, path):
        original = old
        if old is None or old == '' or old == [] or old == {}:
            fact = supported.get(path)
            if fact and fact['value'] == new:
                return copy.deepcopy(new)
            if isinstance(new, dict):
                old = {}
        if isinstance(old, dict) and isinstance(new, dict):
            result = copy.deepcopy(old)
            for key, value in new.items():
                result[key] = fill(old.get(key), value, path+'.'+key)
                if key not in old and result[key] is None:
                    del result[key]
            return result if result else copy.deepcopy(original)
        if isinstance(old, list) and isinstance(new, list) and len(old) == len(new):
            return [fill(a,b,f'{path}[{i}]') for i,(a,b) in enumerate(zip(old,new))]
        return copy.deepcopy(old)

    merged = fill(merged, record['data'], 'data')
    # `find_existing` (called by the caller before `enrich`) already confirmed
    # this is the same object via an independent signal (branch number,
    # address, identifiers). `fill` keeps the stored name on conflict, so a
    # differently-phrased confirmed name is preserved here as an alias
    # instead of being silently discarded.
    from app.entity_dedup import merge_name_variants, remap_name_variant_field_path
    merged = merge_name_variants(merged, record['data'])
    # A fresh fact that still claims the superseded (pre-`fill`) name is
    # re-pointed at the alias it now supports, so it reads as evidence FOR
    # that confirmed variant rather than a spurious conflict against the
    # field `fill` deliberately kept unchanged.
    evidence = [remap_name_variant_field_path(fact, merged) for fact in evidence]
    # These are provenance claims, not substitutes for validated field evidence.
    proofs = before.get('contact_proofs', []) + record['data'].get('contact_proofs', [])
    if proofs:
        merged['contact_proofs'] = list({json.dumps(p,sort_keys=True,ensure_ascii=False):p for p in proofs}.values())
    from app.contact_scope import validate_contact_scopes
    validate_contact_scopes(merged)
    conn.execute('UPDATE extracted_records SET data_json=? WHERE id=?', (json.dumps(merged,ensure_ascii=False),record_id))
    added, unapplied = [], []
    for fact in evidence:
        try:
            _resolve_field_path(merged, fact['field_path'])
        except ValueError:
            unapplied.append(fact)
            continue
        # Same cached observation is not a new check merely because analysis ran later.
        existing = conn.execute('''SELECT e.* FROM record_fact_evidence e JOIN page_snapshots s
            ON s.normalized_url=e.source_snapshot_url AND s.content_hash=e.source_content_hash
            WHERE e.record_id=? AND e.field_path=? AND e.source_url=? AND e.is_current=1''',
            (record_id,fact['field_path'],fact['source_url'])).fetchone()
        if existing:
            from app.fact_verification import _evidence_from_row
            public = _evidence_from_row(existing)
            if all(public.get(k) == v for k,v in fact.items() if k != 'checked_at'):
                continue
        saved = save_fact_evidence(rid,record_id,_connection=conn,**fact)
        if saved.created:
            added.append(saved.evidence_id)
    if merged != before:
        from app.record_fingerprint import record_fingerprint
        conn.execute('DELETE FROM extracted_record_fingerprints WHERE record_id=?',(record_id,))
        conn.execute('INSERT INTO extracted_record_fingerprints(fingerprint,record_id,research_id) VALUES(?,?,?)',
                     (record_fingerprint(rid,row['record_type'],row['source_url'],merged),record_id,rid))
    review = recompute_record_review_status(conn,record_id)
    if merged != before or added or unapplied:
        conn.execute('INSERT INTO record_enrichment_history(id,research_id,record_id,operation_id,before_json,after_json,proposed_json,evidence_json) VALUES(?,?,?,?,?,?,?,?)',
            (str(uuid4()),rid,record_id,operation_id,json.dumps(before,ensure_ascii=False),json.dumps(merged,ensure_ascii=False),payload,json.dumps({'added':added,'unapplied':unapplied},ensure_ascii=False)))
    response = {'record_id':record_id,'created':False,'review_status':review,'evidence_ids':added,'enriched':True}
    conn.execute('INSERT INTO runner_operations VALUES(?,?,?,?)',(rid,operation_id,fingerprint,json.dumps(response)))
    return response


def prepare_rechecks(rid):
    """Explicit offline maintenance: preserve old work and seed cached rechecks."""
    import time
    from app import research_runner_store as store, runner_sources
    with store.connect() as conn:
        row=conn.execute('SELECT * FROM research_runners WHERE research_id=?',(rid,)).fetchone()
        if row is None or row['status'] not in {'paused','limit_reached'} or row['lease_until']>time.time():
            raise ValueError('Rechecks require a stopped, unleased research')
        plan=json.loads(row['plan_json'] or '{}')
        if plan.get('enrichment_version')==1:
            return {'already_prepared':True}
        count=0
        for saved in conn.execute('SELECT * FROM extracted_records WHERE research_id=?',(rid,)).fetchall():
            key='recheck:'+saved['id']
            category=conn.execute('SELECT category_id FROM runner_record_categories WHERE record_id=?',(saved['id'],)).fetchone()
            proposal={'existing_record_id':saved['id'],'record_type':saved['record_type'],
                      'data':json.loads(saved['data_json']),'source_url':saved['source_url'],
                      'evidence':[], 'matches_task':True}
            if category:proposal['category_id']=category[0]
            conn.execute('INSERT OR IGNORE INTO runner_candidates VALUES(?,?,?,?)',
                (rid,key,json.dumps(proposal,ensure_ascii=False),'insufficient_evidence_or_required_fields'))
            snapshot=conn.execute('SELECT text,content_hash FROM page_snapshots WHERE normalized_url=?',(saved['source_url'],)).fetchone()
            payload={'url':saved['source_url'],'candidate_id':key,'providers':[]}
            if category:payload['category_id']=category[0]
            workkey='enrichment-v1:'+saved['id']
            if store.add_work(conn,rid,'page',workkey,payload):
                if snapshot and not runner_sources.source_problem(snapshot['text']):
                    conn.execute("UPDATE runner_work SET status='read' WHERE research_id=? AND kind='page' AND key=?",(rid,workkey))
                count+=1
        plan['enrichment_version']=1
        plan['revision']=plan.get('revision',0)+1
        conn.execute('UPDATE research_runners SET plan_json=? WHERE research_id=?',(json.dumps(plan,ensure_ascii=False),rid))
        result={'recheck_pages_added':count}
        store.event(conn,rid,'runner_existing_records_recheck_prepared',result)
        return result
