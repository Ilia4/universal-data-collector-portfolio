"""Conservative phone ownership checks. Never infer contacts from parent entities."""
from __future__ import annotations

from datetime import UTC, datetime
import re
from urllib.parse import urlsplit

PHONE_KEYS = {'phone','telephone','tel','телефон'}


def phone_fields(data, prefix='data'):
    found = {}
    if isinstance(data, dict):
        for key,value in data.items():
            if key == 'contact_proofs': continue
            path = f'{prefix}.{key}'
            if key.casefold() in PHONE_KEYS and value not in (None,'',[],{}):
                if isinstance(value,list):
                    for i,phone in enumerate(value):
                        if isinstance(phone,(str,int)):found[f'{path}[{i}]']=phone
                        elif isinstance(phone,dict):found.update(phone_fields({'type':'phone',**phone},f'{path}[{i}]'))
                elif isinstance(value,dict):
                    for name in ('value','number'):
                        if value.get(name) not in (None,''):found[f'{path}.{name}']=value[name]
                else:found[path]=value
            elif key == 'value' and str(data.get('type','')).casefold() in PHONE_KEYS and value not in (None,''):
                found[path]=value
            elif isinstance(value,(dict,list)): found.update(phone_fields(value,path))
    elif isinstance(data,list):
        for i,item in enumerate(data): found.update(phone_fields(item,f'{prefix}[{i}]'))
    return found


def _norm(value):
    return ' '.join(re.findall(r'\w+',str(value).casefold()))


def _digits(value):
    return re.sub(r'\D','',str(value))


def _independent_host(url):
    parts=(urlsplit(url).hostname or '').removeprefix('www.').split('.')
    suffix='.'.join(parts[-2:])
    return '.'.join(parts[-3:]) if suffix in {'co.uk','com.au','co.jp','com.br','co.nz'} else suffix


def _qualified_sources(observations):
    return any(kind=='official' for kind,_,_ in observations) or (
        len({host for _,host,_ in observations if host}) >= 2
        and len({text for _,_,text in observations}) >= 2)


def _contact_observation(quote, owner, value):
    """Keep the contact-bearing span, excluding unrelated page chrome.

    A different menu/footer (even included in the model's quotation) cannot
    establish independence of the same owner/phone sentence.
    """
    text=_norm(quote)
    owners=list(re.finditer(r'(?<!\w)'+re.escape(_norm(owner))+r'(?!\w)',text))
    phones=list(re.finditer(r'(?<!\d)'+r' *'.join(_digits(value))+r'(?!\d)',text))
    spans=[text[min(a.start(),b.start()):max(a.end(),b.end())] for a in owners for b in phones]
    return min(spans,key=lambda span:(len(span),span)) if spans else text


def _verified_name_variants(data, evidence):
    """Confirmed alternate names the object's own OWNER text may legitimately
    match, restricted to variants that carry real, checkable evidence.

    `data.name_variants` is only ever populated by `merge_name_variants`
    after identity was independently confirmed (branch number, address,
    identifiers) -- never written here from an arbitrary model-supplied
    alias list. Even so, a variant is trusted for phone-ownership matching
    only if it also has its own source-supported fact at its own field path,
    exactly like the primary name would need for any other required field.
    """
    variants = data.get('name_variants')
    if not isinstance(variants, list):
        return []
    verified = []
    for index, variant in enumerate(variants):
        if not isinstance(variant, str):
            continue
        path = f'data.name_variants[{index}]'
        if any(f.get('field_path') == path and f.get('value') == variant
               and f.get('result') == 'source_supported' and f.get('subject_match') is True
               and f.get('field_match') is True and f.get('source_accessible') is True
               and f.get('source_readable') is True
               for f in evidence):
            verified.append(variant)
    return verified


def _address_corroborates(address, quote):
    """Generic, language-agnostic tie-breaker: does this quote actually
    describe the object at THIS address, not merely one that happens to
    share a branch number? Real same-page phrasing can still drift (data.
    address says "дом 11", the contact card says just "11"; "поселок Х" vs
    "ж/м Х") -- so this asks for every digit-bearing token (the house/unit
    number, the one part an address can't lose without becoming a
    different place) plus at least half of the remaining words, never an
    exact-string match and never a bare coincidence of one shared number.
    """
    address_tokens = _norm(address).split()
    if not address_tokens:
        return False
    quote_tokens = set(_norm(quote).split())
    numeric_tokens = [t for t in address_tokens if any(c.isdigit() for c in t)]
    if not numeric_tokens or not all(t in quote_tokens for t in numeric_tokens):
        return False
    word_tokens = [t for t in address_tokens if t not in numeric_tokens]
    if not word_tokens:
        return True
    return sum(t in quote_tokens for t in word_tokens) / len(word_tokens) >= 0.5


def _owner_matches_via_branch(owner, names, addresses, quote):
    """A within-page owner phrasing that differs from data.name/title can
    still prove the contact belongs to THIS object, but a shared branch/
    filial number is never enough by itself (two unrelated organizations
    can each number a "branch 13", and a multi-branch listing page can mix
    up neighboring cards). Require a second, independent signal: the same
    already-verified quote that names the owner must also corroborate this
    object's own address -- the one piece of context that distinguishes
    this card from a neighboring branch's, and that a shared-headquarters
    label (which carries no branch number at all) can never satisfy.
    """
    from app.entity_dedup import branch_numbers_in_text
    owner_branches = branch_numbers_in_text(owner)
    if not owner_branches:
        return False
    name_branches = set()
    for name in names:
        name_branches |= branch_numbers_in_text(name)
    if not (owner_branches & name_branches):
        return False
    return any(_address_corroborates(address, quote) for address in addresses if address)


def assess_phone(data, path, value, evidence, *, snapshots, identity=None, allowed_purposes=None):
    """Read-only result; a claimed scope is not itself proof of ownership.

    Sources must quote the exact phone and the specific object together. An
    official source suffices; third-party claims need two independent hosts.
    Old dated documents need a fresher corroborating source. Undated sources
    are explicitly reported as such, never assigned fabricated publication dates.
    """
    names = [str(v) for k,v in data.items() if k.casefold() in
             {'name','title','legal_name','company_name','object_name','название'} and isinstance(v,str)]
    names.extend(_verified_name_variants(data, evidence))
    if identity: names.extend(identity)
    addresses = [str(v) for k,v in data.items() if k.casefold() in
                 {'address','full_address','street_address','адрес'} and isinstance(v,str)]
    proofs = data.get('contact_proofs',[])
    if not isinstance(proofs,list): proofs=[]
    valid = []
    notes = set()
    scopes = set()
    purposes = set()
    owners = set()
    allowed_purposes = set(['main'] if allowed_purposes is None else allowed_purposes) & {'main', 'department'}
    ownership_observations = []
    credible_hosts = set()
    for proof in proofs[:100]:
        if not isinstance(proof,dict) or proof.get('field_path') != path: continue
        if 'value' in proof and proof['value'] != value:continue
        owner,purpose,scope = proof.get('owner'),proof.get('purpose'),proof.get('contact_scope')
        if isinstance(owner,str): owners.add(owner)
        if isinstance(purpose,str): purposes.add(purpose)
        if isinstance(scope,str): scopes.add(scope)
        if scope == 'operator_shared' or purpose == 'headquarters': notes.add('headquarters_contact'); continue
        if scope not in {'individual','department'}:
            notes.add('unknown_contact_ownership'); continue
        quote,url = proof.get('excerpt'),proof.get('source_url')
        if not isinstance(quote,str) or len(quote)>1200 or not isinstance(url,str):
            notes.add('missing_relation_quote'); continue
        text=snapshots.get(url)
        if not isinstance(text,str) or _norm(quote) not in _norm(text) or not _norm(quote):
            notes.add('relation_quote_not_in_source'); continue
        # The owner phrasing itself may legitimately differ from data.name
        # (e.g. "Филиал № 13" vs "Библиотека-филиал 13") provided the
        # already-verified quote (never a bare, unverified claim) ties the
        # same branch number AND this object's own address together --
        # never a license to match on branch number alone.
        if not isinstance(owner,str) or not (
            any(_norm(owner)==_norm(name) for name in names)
            or _owner_matches_via_branch(owner, names, addresses, quote)
        ):
            notes.add('owner_does_not_match_object'); continue
        if _norm(owner) not in _norm(quote) or len(_digits(value))<5 or _digits(value) not in _digits(quote):
            notes.add('quote_does_not_link_object_and_phone'); continue
        purpose_conflict = purpose == 'main' and bool(re.search(r'бухгалтер\w*|отдел\w*\s+кадр\w*|accounting|human\s+resources',quote,re.I))
        matches=[f for f in evidence if f.get('field_path')==path and f.get('source_url')==url
                 and f.get('result')=='source_supported' and f.get('subject_match') is True
                 and f.get('field_match') is True and f.get('source_accessible') is True
                 and f.get('source_readable') is True and f.get('value')==value]
        for fact in matches:
            if fact.get('doubt_reason'):
                notes.add('unresolved_source_doubt'); continue
            dates=[fact.get('source_updated_at'),fact.get('publication_date')]
            stamp=next((d for d in dates if d),None)
            if fact.get('potentially_outdated'):
                notes.add('outdated_contact_source'); continue
            if stamp:
                try:
                    date=datetime.fromisoformat(stamp.replace('Z','+00:00'))
                    date=date.astimezone(UTC) if date.tzinfo else date.replace(tzinfo=UTC)
                    if (datetime.now(UTC)-date).days>730:
                        notes.add('outdated_contact_source'); continue
                    if (date-datetime.now(UTC)).total_seconds()>300:
                        notes.add('future_source_date'); continue
                except (ValueError,TypeError):
                    notes.add('invalid_source_date'); continue
            else: notes.add('source_date_unknown')
            # Independence concerns the contact observation, never surrounding
            # menus, advertising, headers or footers from the complete page.
            observation=(fact.get('source_type'),_independent_host(url),_contact_observation(quote,owner,value))
            ownership_observations.append(observation)
            credible_hosts.add(_independent_host(url))
            if purpose_conflict:
                notes.add('purpose_conflicts_with_quote'); continue
            if purpose not in allowed_purposes:
                notes.add('contact_purpose_not_allowed'); continue
            valid.append(observation)
    # Distinct hosts alone do not turn an exact syndicated copy into an
    # independent observation. Unknown lineage remains visible to callers.
    direct = _qualified_sources(valid)
    if not direct and len({host for _,host,_ in valid if host})>=2 and len({text for _,_,text in valid})<2:
        notes.add('non_independent_contact_observations')
    if not direct and not notes: notes.add('missing_phone_ownership_evidence')
    return {'status':'confirmed_object_contact' if direct else 'unconfirmed_object_contact',
            'direct':direct,'owners':sorted(owners),'purposes':sorted(purposes),'scopes':sorted(scopes),
            'ownership_supported':_qualified_sources(ownership_observations),
            'source_types':sorted({kind for kind,_,_ in ownership_observations if kind}),
            'credible_hosts':sorted(credible_hosts),
            'allowed_purposes':sorted(allowed_purposes),'reasons':sorted(notes)}


def required_phone_checks(record, required, evidence, snapshots, roles=None, allowed_purposes=None):
    from app.fact_verification import _resolve_field_path
    fields=phone_fields(record['data'])
    roles=roles or {}
    for path in required:
        if path.rsplit('.',1)[-1].casefold() in PHONE_KEYS or roles.get(path)=='phone':
            try:fields[path]=_resolve_field_path(record['data'],path)
            except ValueError:fields[path]=None
    identity=[]
    for path,role in roles.items():
        if role in {'name','identity'}:
            try: identity.append(str(_resolve_field_path(record['data'],path)))
            except ValueError: pass
        if role=='phone':
            try: fields[path]=_resolve_field_path(record['data'],path)
            except ValueError: pass
    return {path:assess_phone(record['data'],path,value,evidence,snapshots=snapshots,identity=identity,allowed_purposes=allowed_purposes)
            for path,value in fields.items() if path in required or any(path.startswith(p+'.') or path.startswith(p+'[') for p in required)}


def target_eligible_records(conn, rid, records, plan):
    """Read-only target gate, including historical rows. Never rewrite history."""
    from app.object_quality import evaluate_object
    return [record for record in records if evaluate_object(conn,record['id'])['target_eligible']]
