"""Durable source diversity and incomplete-object follow-ups, without site bypasses."""
from __future__ import annotations

import json
import os
import re
from urllib.parse import urlsplit

from app.runner_contract import usable_source


def source_problem(text):
    body = ' '.join((text or '').split())
    if not usable_source(body):
        return 'insufficient_content'
    # Detect challenge pages, not articles merely mentioning access controls.
    if len(body) < 3000 and re.search(
        r'^(?:проверка безопасности|подтвердите,? что вы|проверка браузера|'
        r'just a moment|checking your browser|verify (?:that )?you are human|'
        r'access denied|доступ ограничен|attention required!?.*cloudflare)', body, re.I
    ):
        return 'access_challenge'
    return None


def domain(url):
    return (urlsplit(url).hostname or '').lower().removeprefix('www.')


def degraded_domains(conn, rid):
    """Latest outcome per URL, not retry count. Exact hosts retain useful mirrors.

    Recomputed from existing events, so a restart preserves the policy without
    schema changes; successful later reads can restore a host's priority.
    """
    latest = {}
    for row in conn.execute("SELECT event_type,payload FROM events WHERE research_id=? AND event_type IN ('page_read','page_error') ORDER BY id", (rid,)):
        payload = json.loads(row['payload'])
        if payload.get('url'):
            latest[payload['url']] = row['event_type'] == 'page_error'
    counts = {}
    for url, failed in latest.items():
        totals = counts.setdefault(domain(url), [0, 0])
        totals[0 if failed else 1] += 1
    return {host for host, (bad, good) in counts.items() if bad >= 3 and bad > good}


def restricted_to_bad_host(query, bad):
    sites = re.findall(r'(?<!\S)site:([^\s]+)', query, flags=re.I)
    return any(domain('https://' + site.strip('"')) in bad for site in sites)


def diversify(conn, rid, categories, add_work):
    """Add a bounded, deduplicated escape from failed site-restricted searches.

    No discarded work, new budgets or network requests here. All searches use
    the ordinary reservation and provider path when the Runner is resumed.
    """
    bad = degraded_domains(conn, rid)
    if not bad:
        return 0
    added = 0
    for category in categories or [{'id': None, 'label': ''}]:
        if category.get('confirmed', 0) >= category.get('target', 1):
            continue
        rows = conn.execute("SELECT payload FROM runner_work WHERE research_id=? AND kind='search'", (rid,)).fetchall()
        queries = [json.loads(row['payload']) for row in rows]
        affected = [p['query'] for p in queries if p.get('category_id') == category['id'] and restricted_to_bad_host(p['query'], bad)]
        if not affected:
            continue
        base = re.sub(r'(?<!\S)site:[^\s]+', '', affected[0], flags=re.I).strip()
        if not base:
            base = category['label']
        # Alternative source classes are hints, not a domain whitelist.
        for suffix in ('', 'справочник организаций контакты', 'реестр контакты',
                       'закупочная документация контакты', 'региональные источники контакты'):
            query = ' '.join((base, suffix)).strip()[:500]
            added += add_work(conn, rid, 'search', query, {
                'query': query, 'category_id': category['id'],
                'source_diversification': True})
    return added


def underserved_type(conn, rid, rows):
    """For tasks naming several object types, the type that has had the fewest
    searches so far among those that still have searches waiting. Follow-ups
    about one type must not use up every search while another type was never
    searched. None when fairness does not apply (one type, or an even split)."""
    from app.runner_contract import type_matches
    row = conn.execute('SELECT plan_json FROM research_runners WHERE research_id=?', (rid,)).fetchone()
    types = (json.loads(row[0] or '{}') if row else {}).get('required_types') or []
    if len(types) < 2:
        return None
    def kind_of(query):
        found = [t['id'] for t in types if type_matches(query, t)]
        return found[0] if len(found) == 1 else None
    load = {t['id']: 0 for t in types}
    for (payload,) in conn.execute("SELECT payload FROM runner_work WHERE research_id=? AND kind='search' "
                                   "AND status IN ('done','running','failed')", (rid,)):
        t = kind_of(json.loads(payload).get('query', ''))
        if t:
            load[t] += 1
    waiting = {kind_of(json.loads(r['payload']).get('query', '')) for r in rows if r['kind'] == 'search'} - {None}
    if len(waiting) < 1 or len({load[t] for t in load}) == 1:
        return None
    best = min(waiting, key=lambda t: load[t])
    return best if load[best] < max(load.values()) else None, kind_of


def candidate_page_limit():
    """Analysed follow-up pages after which a candidate that is still incomplete
    is dropped. Tunable per server (UDC_CANDIDATE_PAGE_LIMIT)."""
    try:
        return max(1, int(os.getenv('UDC_CANDIDATE_PAGE_LIMIT', '10')))
    except ValueError:
        return 10


def abandon_exhausted_candidates(conn, rid, limit=None):
    """Drop candidates whose required data was not found within `limit` analysed
    follow-up pages, and cancel their queued pages/searches. Returns their keys.
    Without this, a firm with no findable contacts kept drawing searches and
    pages for the whole study (bea67e14: 28 of 30 searches went to ~10 firms)."""
    limit = limit or candidate_page_limit()
    keys = [row[0] for row in conn.execute(
        "SELECT json_extract(payload,'$.candidate_id') k FROM runner_work WHERE research_id=? AND kind='page' "
        "AND status='done' AND json_extract(payload,'$.candidate_id') IS NOT NULL GROUP BY k HAVING count(*)>=?",
        (rid, limit))]
    dropped = []
    for key in keys:
        changed = conn.execute(
            "UPDATE runner_candidates SET reason='abandoned_after_page_limit' WHERE research_id=? AND candidate_key=? "
            "AND reason='insufficient_evidence_or_required_fields'", (rid, key)).rowcount
        if changed:
            conn.execute("UPDATE runner_work SET status='skipped_policy',error='candidate_abandoned' WHERE research_id=? "
                         "AND status='pending' AND json_extract(payload,'$.candidate_id')=?", (rid, key))
            dropped.append(key)
    return dropped


def select_work(conn, rid, rows, concurrency):
    """Prefer available alternative hosts/searches to repeatedly failed hosts."""
    bad = degraded_domains(conn, rid)
    fair = underserved_type(conn, rid, rows)
    # Candidates take turns: the one that has had the fewest follow-up searches first.
    searched = {}
    for (payload,) in conn.execute("SELECT payload FROM runner_work WHERE research_id=? AND kind='search' "
                                   "AND status IN ('done','running','failed')", (rid,)):
        who = json.loads(payload).get('candidate_id')
        if who:
            searched[who] = searched.get(who, 0) + 1
    def turn(row):
        return searched.get(json.loads(row['payload']).get('candidate_id'), 0) if row['kind'] == 'search' else 0
    def rank(row):
        p = json.loads(row['payload'])
        if row['kind'] == 'page':
            return 3 if domain(p['url']) in bad else 1
        if restricted_to_bad_host(p['query'], bad):
            return 4
        if fair and fair[0] and fair[1](p['query']) == fair[0]:
            return -1  # the starved type's searches go first
        return 0 if p.get('source_diversification') or p.get('candidate_id') else 2
    rows = sorted(rows, key=lambda row: (rank(row), turn(row)))  # stable FIFO inside each priority and turn
    if not rows:
        return [], []
    kind, priority = rows[0]['kind'], rank(rows[0])
    chosen = [r for r in rows if r['kind'] == kind and rank(r) == priority]
    return (chosen[:concurrency*5], []) if kind == 'page' else ([], chosen[:concurrency])


def candidate_name(record):
    for key in ('name', 'title', 'legal_name', 'company_name', 'object_name', 'название', 'наименование'):
        value = record.get('data', {}).get(key)
        if isinstance(value, str) and 2 <= len(value.strip()) <= 250:
            return value.strip()
    return None


def candidate_queries(conn, rid, key, record, required, add_work):
    """Contact follow-ups are bound to an identity, never a guessed telephone."""
    from app import research_planner
    if research_planner.enabled(conn, rid):
        return research_planner.followups(conn, rid, key, record, required, add_work)
    from app.fact_verification import _resolve_field_path
    name = candidate_name(record)
    if not name or not record.get('matches_task'):
        return 0
    missing = []
    for path in required:
        try:
            value = _resolve_field_path(record['data'], path)
        except ValueError:
            value = None
        if value in (None, '') or record.get('_phone_checks',{}).get(path,{}).get('direct') is False or not any(f['field_path'] == path and f.get('result') == 'source_supported'
                                         and f.get('subject_match') is True for f in record.get('evidence', [])):
            missing.append(path.removeprefix('data.'))
    if not missing:
        return 0
    location = ' '.join(str(record['data'][p]) for p in ('city', 'region', 'address')
                        if isinstance(record['data'].get(p), str))[:160]
    contact = any(re.search(r'phone|tel|contact|email|телефон|контакт', p, re.I) for p in missing)
    suffixes = ('контакты телефон', 'справочник контакты', 'закупочная документация телефон') if contact else (' '.join(missing),)
    count = 0
    for suffix in suffixes:
        query = f'"{name}" {location} {suffix}'.strip()[:500]
        count += add_work(conn, rid, 'search', query, {
            'query': query, 'candidate_id': key, 'category_id': record.get('category_id')})
    return count


def prepare_paused_strategy(rid):
    """Explicit maintenance, never called by dispatch or resuming a study.

    Keep old work and model responses. Reinspect cached usable pages of still
    unsatisfied categories under new instructions; no network/model invocation.
    """
    import time
    from app import research_runner_store as store
    with store.connect() as conn:
        row = conn.execute('SELECT * FROM research_runners WHERE research_id=?', (rid,)).fetchone()
        if row is None or row['status'] != 'paused' or row['lease_until'] > time.time():
            raise ValueError('Strategy maintenance requires a paused, unleased research')
        plan = json.loads(row['plan_json'])
        if plan.get('source_strategy_version') == 1:
            return {'already_applied': True}
        categories = plan.get('categories', [])
        from app.runner_identity import unique_verified_records
        verified = {r['id'] for r in unique_verified_records(conn, rid)}
        assignments = {r['record_id']: r['category_id'] for r in conn.execute('SELECT * FROM runner_record_categories WHERE research_id=?', (rid,))}
        categories = [{**c, 'confirmed': sum(assignments.get(k) == c['id'] for k in verified)} for c in categories]
        searches = diversify(conn, rid, categories, store.add_work)
        eligible = {c['id'] for c in categories if c['confirmed'] < c['target']}
        replayed = 0
        for work in conn.execute("SELECT * FROM runner_work WHERE research_id=? AND kind='page' AND status='done' ORDER BY rowid", (rid,)).fetchall():
            p = json.loads(work['payload'])
            if categories and p.get('category_id') not in eligible:
                continue
            if conn.execute("SELECT 1 FROM extracted_records WHERE research_id=? AND source_url=? AND review_status='verified'", (rid,p['url'])).fetchone():
                continue  # Already established objects do not need fresh model turns.
            snapshot = conn.execute('SELECT text FROM page_snapshots WHERE normalized_url=?', (p['url'],)).fetchone()
            if snapshot is None or source_problem(snapshot['text']):
                continue
            key = 'strategy-v1:' + p['url']
            if store.add_work(conn, rid, 'page', key, p):
                conn.execute("UPDATE runner_work SET status='read' WHERE research_id=? AND kind='page' AND key=?", (rid, key))
                replayed += 1
        plan['source_strategy_version'] = 1
        plan['revision'] = plan.get('revision', 0) + 1
        conn.execute('UPDATE research_runners SET plan_json=? WHERE research_id=?', (json.dumps(plan, ensure_ascii=False), rid))
        result = {'searches_added': searches, 'cached_pages_queued_for_reinspection': replayed,
                  'degraded_hosts': sorted(degraded_domains(conn, rid)), 'status': 'paused'}
        store.event(conn, rid, 'runner_source_strategy_updated', result)
        return result
