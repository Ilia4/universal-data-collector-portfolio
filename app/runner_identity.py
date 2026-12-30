"""Conservative target accounting, independent of model-assigned record types.

An unresolved exact-name collision cannot satisfy another target slot. It is
not a merge: all existing rows/evidence remain intact and candidates can be
disambiguated with addresses or identifiers. Similar names alone never match.
"""
import json
from app.record_fingerprint import canonical_json

from app.entity_dedup import compare_entities, entity_signature, normalize_phone


def _identity_fields(data):
    # Related contacts, authors or locations are not the object's own identity.
    return {key: value for key, value in data.items()
            if not isinstance(value, dict)
            and not (isinstance(value, list) and any(isinstance(x, (dict, list)) for x in value))}


def _headquarters_phones(data):
    """Phone values this object's own evidence marks as the parent
    organization's shared contact. A headquarters number is never the
    branch's own identity, so it must not count toward matching one."""
    values = set()
    if not isinstance(data, dict):
        return values
    for proof in data.get("contact_proofs") or []:
        if not isinstance(proof, dict):
            continue
        if proof.get("scope") == "operator_shared" or proof.get("purpose") == "headquarters":
            value = proof.get("value")
            if value is not None:
                normalized = normalize_phone(value)
                if normalized:
                    values.add(normalized)
    return values


def same_target_candidate(left, right):
    if left and canonical_json(left) == canonical_json(right):
        return True
    exclude_phones = frozenset(_headquarters_phones(left) | _headquarters_phones(right))
    left, right = _identity_fields(left), _identity_fields(right)
    a = entity_signature(left, exclude_phones=exclude_phones)
    b = entity_signature(right, exclude_phones=exclude_phones)
    if a["addresses"] and b["addresses"] and not a["addresses"] & b["addresses"]:
        return False
    # A different branch/filial number is conclusive on its own: it must
    # never be overridden by a shared parent-organization name or contact.
    if a["branch_numbers"] and b["branch_numbers"] and not a["branch_numbers"] & b["branch_numbers"]:
        return False
    # Only comparable, named identifier namespaces can prove distinct identity.
    # Source-local external IDs must not defeat cross-source duplicate detection.
    namespaces = {x.split(":", 1)[0] for x in a["identifiers"]} & {x.split(":", 1)[0] for x in b["identifiers"]}
    for namespace in namespaces - {"identifier", "external_id"}:
        first = {x for x in a["identifiers"] if x.startswith(namespace+":")}
        second = {x for x in b["identifiers"] if x.startswith(namespace+":")}
        if not first & second:
            return False
    match, _ = compare_entities(left, right, exclude_phones=exclude_phones)
    # A bare "candidate" grade (e.g. an uncorroborated shared branch number
    # with no address/identifier backing it) is a hint for human review, not
    # proof: it must never by itself drive an automatic merge. Only "exact"
    # or a literal confirmed-name overlap decide identity here.
    return match == "exact" or bool(a["names"] & b["names"])


def unique_verified_records(conn, research_id, *, qualities=None):
    representatives = []
    buckets = {}
    records = []
    for row in conn.execute(
        "SELECT id,data_json FROM extracted_records WHERE research_id=? "
        "ORDER BY created_at,id", (research_id,)
    ):
        data = json.loads(row['data_json'])
        from app.object_quality import evaluate_object
        quality = qualities[row['id']] if qualities is not None else evaluate_object(conn,row['id'],data=data)
        if not quality['target_eligible']:
            continue
        signature = entity_signature(_identity_fields(data))
        keys = [(kind, value) for kind in ("names", "identifiers") for value in signature[kind]]
        keys.append(("data", canonical_json(data)))
        possible = set().union(*(buckets.get(key, set()) for key in keys)) if keys else set()
        if not any(same_target_candidate(data, representatives[i]) for i in possible):
            index = len(representatives)
            representatives.append(data)
            records.append({'id': row['id'], 'data': data})
            for key in keys:
                buckets.setdefault(key, set()).add(index)
    return records


def unique_verified_count(conn, research_id):
    return len(unique_verified_records(conn, research_id))
