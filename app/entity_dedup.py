from __future__ import annotations

import re
import unicodedata
from typing import Any
from urllib.parse import urlsplit


NAME_KEYS = frozenset({"name", "title", "legal_name", "company_name", "object_name"})
# Confirmed alternate names for the same object, accumulated only after
# identity was already established by an independent signal (see
# merge_name_variants). Never a license to fuzzy-match arbitrary text.
ALIAS_KEYS = frozenset({"name_variants", "aliases", "also_known_as", "confirmed_name_variants"})
ADDRESS_KEYS = frozenset({"address", "full_address", "street_address"})
PHONE_KEYS = frozenset({"phone", "telephone", "tel"})
DOMAIN_KEYS = frozenset({"website", "site", "domain"})
IDENTIFIER_KEYS = frozenset({
    "inn", "ogrn", "isbn", "sku", "gtin", "ean", "registration_number",
    "external_id", "identifier",
})
BRANCH_KEYS = frozenset({
    "branch_number", "filial_number", "department_number", "unit_number", "office_number",
})

# Words that introduce a subdivision index (филиал/отделение/branch/...).
# Deliberately excludes building/block words like "корпус": those number the
# building, not the branch, and would let unrelated branches collide.
_BRANCH_WORD = r"(?:фили[ае]л\w*|отделени\w*|подразделени\w*|представительств\w*|branch\w*|unit\w*|department\w*)"
_BRANCH_NUMBER_RE = re.compile(_BRANCH_WORD + r"\D{0,8}0*(\d{1,5})(?!\d)", re.IGNORECASE)
_BARE_NUMBER_RE = re.compile(r"№\s*0*(\d{1,5})(?!\d)")


def _text(value: Any) -> str:
    if not isinstance(value, (str, int)) or isinstance(value, bool):
        return ""
    normalized = unicodedata.normalize("NFKC", str(value)).casefold().strip()
    return re.sub(r"[^\w]+", " ", normalized, flags=re.UNICODE).strip()


def _phone(value: Any) -> str:
    digits = re.sub(r"\D", "", str(value))
    return digits[-10:] if len(digits) >= 10 else digits


def normalize_phone(value: Any) -> str:
    """Public alias of the internal phone key, for callers outside this module."""
    return _phone(value)


def branch_numbers_in_text(value: Any) -> set[str]:
    """Public alias of the internal branch/filial-number extractor.

    Lets a caller outside this module (the within-page phone-ownership gate
    in `phone_quality`) recognize that two differently-phrased strings name
    the same numbered subdivision ("Филиал № 13" / "филиал 13"), without
    duplicating the branch-word regex.
    """
    return _branch_numbers_in_text(_raw_casefold(value))


def _raw_casefold(value: Any) -> str:
    if not isinstance(value, (str, int)) or isinstance(value, bool):
        return ""
    return unicodedata.normalize("NFKC", str(value)).casefold()


def _branch_numbers_in_text(raw_text: str) -> set[str]:
    found: set[str] = set()
    for pattern in (_BRANCH_NUMBER_RE, _BARE_NUMBER_RE):
        for match in pattern.finditer(raw_text):
            found.add(match.group(1).lstrip("0") or "0")
    return found


def _branch_number_field(value: Any) -> str:
    digits = re.sub(r"\D", "", str(value))
    return (digits.lstrip("0") or "0") if digits else ""


def _domain(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    candidate = value.strip()
    if "@" in candidate and "://" not in candidate:
        candidate = candidate.rsplit("@", 1)[-1]
    if "://" not in candidate:
        candidate = "https://" + candidate
    try:
        host = (urlsplit(candidate).hostname or "").lower()
    except ValueError:
        return ""
    return host.removeprefix("www.")


def entity_signature(data: dict[str, Any], *, exclude_phones: frozenset[str] = frozenset()) -> dict[str, set[str]]:
    """Structural identity signals only: exact alias text, a regex-extracted
    branch/filial number, address, phone, domain, identifiers. No fuzzy or
    partial string similarity is ever used to equate two different names.

    `exclude_phones` strips specific normalized phone values (e.g. a
    headquarters-shared number) so they never count as evidence that two
    records are the same branch.
    """
    values: dict[str, set[str]] = {
        "names": set(), "addresses": set(), "phones": set(),
        "domains": set(), "identifiers": set(), "branch_numbers": set(),
    }

    def visit(current: Any, key: str = "") -> None:
        key = key.casefold()
        if isinstance(current, dict):
            for child_key, child_value in current.items():
                visit(child_value, str(child_key))
            return
        if isinstance(current, list):
            for item in current:
                visit(item, key)
            return
        if key in NAME_KEYS or key in ALIAS_KEYS:
            value = _text(current)
            if value:
                values["names"].add(value)
            values["branch_numbers"] |= _branch_numbers_in_text(_raw_casefold(current))
        elif key in ADDRESS_KEYS:
            value = _text(current)
            if value:
                values["addresses"].add(value)
        elif key in PHONE_KEYS:
            value = _phone(current)
            if value and value not in exclude_phones:
                values["phones"].add(value)
        elif key in DOMAIN_KEYS:
            value = _domain(current)
            if value:
                values["domains"].add(value)
        elif key in IDENTIFIER_KEYS:
            value = _text(current)
            if value:
                values["identifiers"].add(f"{key}:{value}")
        elif key in BRANCH_KEYS:
            value = _branch_number_field(current)
            if value:
                values["branch_numbers"].add(value)

    visit(data)
    return values


def compare_entities(
    left: dict[str, Any], right: dict[str, Any], *, exclude_phones: frozenset[str] = frozenset()
) -> tuple[str | None, list[str]]:
    """Return exact/candidate only when signals are conservative.

    Conflicting addresses prevent automatic equality, which protects real
    branches that share organization-level identifiers or contacts.
    Conflicting branch/filial numbers are an even harder stop: no other
    shared signal (parent-organization name, a shared headquarters contact)
    can override two explicitly different branch numbers.
    """

    first = entity_signature(left, exclude_phones=exclude_phones)
    second = entity_signature(right, exclude_phones=exclude_phones)
    shared = {
        key: first[key] & second[key]
        for key in first
    }
    address_conflict = bool(
        first["addresses"] and second["addresses"]
        and not shared["addresses"]
    )
    branch_conflict = bool(
        first["branch_numbers"] and second["branch_numbers"]
        and not shared["branch_numbers"]
    )
    if branch_conflict:
        return None, []
    name_match = bool(shared["names"])
    strong_match = bool(shared["identifiers"])
    contact_match = bool(shared["phones"] or shared["domains"])
    branch_match = bool(shared["branch_numbers"])
    # A shared branch number alone can coincide across unrelated organizations
    # (two different chains both numbering a "branch 13"); require a second,
    # independent signal before treating it as proof rather than a candidate.
    # A shared domain does NOT count here: a directory/platform page listing
    # many unrelated organizations' branches (or a shared booking/CRM host)
    # would otherwise let two different organizations' "branch 13" merge on
    # nothing but both being listed on the same site. Only an address or a
    # genuine identifier (INN/OGRN/...) corroborates a bare branch number.
    corroborated_branch = branch_match and bool(
        shared["addresses"] or shared["identifiers"]
    )

    if not address_conflict and (
        (strong_match and (name_match or not first["names"] or not second["names"]))
        or (name_match and shared["addresses"] and contact_match)
        or corroborated_branch
    ):
        reasons = [key for key, values in shared.items() if values]
        return "exact", reasons
    if (name_match or branch_match) and (strong_match or contact_match or address_conflict or branch_match):
        reasons = [key for key, values in shared.items() if values]
        if address_conflict:
            reasons.append("conflicting_addresses")
        return "candidate", reasons
    return None, []


def merge_name_variants(current_data: dict[str, Any], previous_data: dict[str, Any]) -> dict[str, Any]:
    """Preserve every distinct confirmed name phrasing seen for this object.

    Call only AFTER identity was independently confirmed (branch number,
    address, identifiers, prior variants) — never to establish identity.
    Keeps `current_data`'s own fields untouched; only adds/extends
    `name_variants` so a later match can use the alias without re-deriving it.
    """
    if not isinstance(current_data, dict) or not isinstance(previous_data, dict):
        return current_data
    seen: set[str] = set()
    variants: list[str] = []

    def collect(data: dict[str, Any]) -> None:
        for key, value in data.items():
            if key.casefold() in ALIAS_KEYS and isinstance(value, list):
                for item in value:
                    if isinstance(item, str):
                        norm = _text(item)
                        if norm and norm not in seen:
                            seen.add(norm)
                            variants.append(item)
            elif key.casefold() in NAME_KEYS and isinstance(value, str):
                norm = _text(value)
                if norm and norm not in seen:
                    seen.add(norm)
                    variants.append(value)

    collect(current_data)
    collect(previous_data)
    if len(variants) <= 1:
        return current_data
    result = dict(current_data)
    result["name_variants"] = variants
    return result


def remap_name_variant_field_path(fact: dict[str, Any], merged_data: dict[str, Any]) -> dict[str, Any]:
    """Re-point a fact at the confirmed alias it actually supports.

    If `fact`'s claimed value no longer matches what the merged record holds
    at `fact['field_path']`, but that exact value is one of the record's
    `name_variants`, the fact is returned pointing at that variant's own
    path instead -- so it becomes real, checkable evidence FOR the alias,
    never a stale claim misread as a conflict against the current value.
    A value that isn't a confirmed variant is returned unchanged: this is
    never a license to invent or trust an unverified alias.
    """
    variants = merged_data.get("name_variants")
    if not isinstance(variants, list):
        return fact
    value = fact.get("value")
    if value not in variants:
        return fact
    from app.fact_verification import _resolve_field_path
    try:
        current = _resolve_field_path(merged_data, fact.get("field_path", ""))
    except (ValueError, KeyError, TypeError):
        current = None
    if current == value:
        return fact
    return {**fact, "field_path": f"data.name_variants[{variants.index(value)}]"}
