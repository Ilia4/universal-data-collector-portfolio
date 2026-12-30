"""One read-only, explainable quality decision for review, quotas and exports.

Stored review_status is a historical cache, never evidence. No migration or
implicit rewriting of observations is needed to evaluate historical objects.
"""
import json
import re


def evaluate_object(conn, record_id, *, data=None):
    from app.fact_verification import (
        _comparison_json, _evidence_from_row, _fact_review_status,
        _normalized_quote, _resolve_field_path, _required_field_paths, _evidence_covers_path,
    )
    from app.phone_quality import required_phone_checks, phone_fields, assess_phone

    row = conn.execute('SELECT * FROM extracted_records WHERE id=?', (record_id,)).fetchone()
    if row is None:
        raise ValueError('Record not found')
    data = json.loads(row['data_json']) if data is None else data
    plan = {}
    if conn.execute("SELECT 1 FROM sqlite_master WHERE name='research_runners'").fetchone():
        runner = conn.execute('SELECT plan_json FROM research_runners WHERE research_id=?', (row['research_id'],)).fetchone()
        plan = json.loads(runner[0] or '{}') if runner else {}
    task = conn.execute('SELECT task FROM researches WHERE id=?', (row['research_id'],)).fetchone()[0]
    required = plan.get('required_fields') if plan.get('contract_version') == 2 else None
    required = required or sorted(_required_field_paths(data))
    def is_required(path):
        return any(_evidence_covers_path(path,p) or _evidence_covers_path(p,path) for p in required)
    # An unqualified phone request is not implicitly a main/reception request.
    # Explicit main-only contracts remain strict. Unknown ownership is never OK.
    main_only = bool(re.search(r'\b(?:main|primary)\s+(?:phone|contact)|(?:основн\w*|главн\w*)\s+(?:телефон\w*|контакт\w*)', task, re.I))
    allowed = ['main'] if main_only else ['main', 'department']
    if 'allowed_contact_purposes' in plan:
        allowed = [p for p in plan['allowed_contact_purposes'] if p in allowed]
    facts, snapshots, conflicts, historical, stale, valid_rows = [], {}, set(), [], [], []
    field_issues = {}
    def issue(path, reason):
        field_issues.setdefault(path,set()).add(reason)
    for evidence in conn.execute('SELECT e.*,s.text AS source_text,s.content_hash AS live_hash FROM record_fact_evidence e LEFT JOIN page_snapshots s ON s.normalized_url=e.source_snapshot_url WHERE e.record_id=? AND e.is_current=1', (record_id,)):
        if not evidence['source_content_hash']:
            issue(evidence['field_path'],'unbound_evidence')
            historical.append(evidence['id']); continue
        if evidence['live_hash'] != evidence['source_content_hash']:
            issue(evidence['field_path'],'snapshot_changed')
            stale.append(evidence['id']); continue
        fact = _evidence_from_row(evidence)
        text = evidence['source_text'] or ''
        if not _normalized_quote(fact['excerpt']) or _normalized_quote(fact['excerpt']) not in _normalized_quote(text):
            issue(fact['field_path'],'quote_not_in_snapshot')
            stale.append(fact['id']); continue
        if plan.get('contract_version') == 2 and len(text.strip()) < 80:
            issue(fact['field_path'],'insufficient_content')
            stale.append(fact['id']); continue
        snapshots[fact['source_url']] = text
        facts.append(fact)
        if fact['potentially_outdated']: issue(fact['field_path'],'potentially_outdated')
        if fact.get('doubt_reason'): issue(fact['field_path'],'source_doubt')
        if fact['source_accessible'] and fact['source_readable'] and fact['subject_match'] and fact['field_match']:
            if not fact['potentially_outdated'] and not fact.get('doubt_reason'):
                valid_rows.append(evidence)
            try:
                matches = _comparison_json(fact['field_path'], fact['value']) == _comparison_json(fact['field_path'], _resolve_field_path(data, fact['field_path']))
            except ValueError:
                matches = False
            if fact['result'] == 'conflicting' or (fact['result'] == 'source_supported' and not matches):
                conflicts.add(fact['field_path'])
                issue(fact['field_path'],'conflicting_values')
    checks = required_phone_checks({'data': data}, plan.get('required_fields', []), facts, snapshots, plan.get('field_roles'), allowed_purposes=allowed)
    all_checks = {path: checks.get(path) or assess_phone(data,path,value,facts,snapshots=snapshots,allowed_purposes=allowed)
                  for path,value in phone_fields(data).items()}
    status = _fact_review_status(conn, record_id, data, evidence_rows=valid_rows)
    # Optional issues remain visible, but only required-field quality controls
    # eligibility. Parent/child overlap is token based (including arrays).
    reasons = []
    if conflicts: reasons.append('conflicting_fields')
    if stale: reasons.append('source_requires_reverification')
    if historical: reasons.append('historical_evidence_requires_reverification')
    if any('source_doubt' in issues for issues in field_issues.values()): reasons.append('source_doubt')
    if status != 'verified': reasons.append('required_fields_not_fully_supported')
    if any(not check['direct'] for check in checks.values()):
        reasons.append('required_phone_not_eligible')
        if status == 'verified': status = 'partially_verified'
    def supports(fact,path):
        try:
            return fact['verification_result']=='source_supported' and _evidence_covers_path(fact['field_path'],path) and _comparison_json(fact['field_path'],json.loads(fact['value_json']))==_comparison_json(fact['field_path'],_resolve_field_path(data,fact['field_path']))
        except ValueError:
            return False
    # Bad observations cannot supply support, but do not veto a clean
    # confirmation. Real conflicts remain blocking on required fields.
    blocking_conflicts = sorted(path for path in conflicts if is_required(path))
    blocking_stale = sorted(path for path,issues in field_issues.items()
        if issues & {'snapshot_changed','quote_not_in_snapshot','insufficient_content'}
        and any((_evidence_covers_path(path,p) or _evidence_covers_path(p,path))
                and not any(supports(f,p) for f in valid_rows) for p in required))
    if status == 'verified' and (blocking_conflicts or blocking_stale):
        status = 'partially_verified'
    paths=set(_required_field_paths(data)) | set(required) | set(plan.get('optional_fields',[])) | set(field_issues)
    # Proof metadata is not a user field requiring its own factual verification.
    paths={p for p in paths if not p.startswith('data.contact_proofs')}
    field_quality={}
    for path in sorted(paths):
        issues=set(field_issues.get(path,set()))
        supported=any(supports(f,path) for f in valid_rows)
        contact=all_checks.get(path)
        if contact and not contact['direct']:
            issues.add('phone_quality_not_sufficient')
            issues.update(contact['reasons'])
        # A clean confirmation supports the field; a second, doubtful source
        # remains a warning rather than downgrading that confirmation.
        field_status=('conflicting' if path in conflicts else 'source_supported' if supported and (not contact or contact['direct']) else 'requires_reverification' if issues else 'unverified')
        field_quality[path]={'required':is_required(path),'status':field_status,
                             'value_supported':supported,'reasons':sorted(issues)}
    return {'version': 2, 'record_id': record_id, 'stored_review_status': row['review_status'],
            'review_status': status, 'target_eligible': status == 'verified',
            'review_scope':'required_fields', 'required_fields':required,
            'field_quality':field_quality,
            'optional_quality':{p:q for p,q in field_quality.items() if not q['required']},
            'blocking_conflicting_fields':blocking_conflicts,'blocking_stale_fields':blocking_stale,
            'phone_checks': checks, 'all_phone_checks': all_checks, 'conflicting_fields': sorted(conflicts),
            'historical_evidence_ids': historical, 'stale_evidence_ids': stale,
            'allowed_contact_purposes': allowed, 'reasons': reasons}
