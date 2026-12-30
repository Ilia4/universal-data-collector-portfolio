"""Task contracts, arbitrary counted categories and conservative source quality."""
import re
import unicodedata

MIN_SOURCE_CHARS = 80
_COUNT = re.compile(r'(?<![\w-])(\d{1,5})\s+([^\W\d_])', re.UNICODE)
_JOIN = re.compile(r'(?:\s*[,;+]\s*(?:(?:и|and)\s*)?|\s+(?:и|and)\s*)$', re.I)
_BUDGET = re.compile(r'^(?:страниц|чтени|запрос|поисков|секунд|минут|час|pages?|reads?|search|minutes?|seconds?)', re.I)


def counted_categories(task):
    # Only the collection clause. Budgets/years/numbered lists are not quotas.
    clause = re.split(r'[.!?\n]', task, maxsplit=1)[0]
    clause = re.split(r'=|\b(?:всего|итого|total)\b',clause,maxsplit=1,flags=re.I)[0]
    clause = re.split(r'\b(?:не более|максимум|лимит|at most|maximum)\b',clause,maxsplit=1,flags=re.I)[0].rstrip(' ,;')
    matches = list(_COUNT.finditer(clause))
    if len(matches) < 2:
        return []
    categories = []
    for index, match in enumerate(matches):
        end = matches[index+1].start() if index+1 < len(matches) else len(clause)
        label = clause[match.start(2):end].strip()
        if index+1==len(matches):
            label=re.split(r'\s+(?:и|and)\s+(?:пришли|отправь|сохрани|send|save|export)\b',label,maxsplit=1,flags=re.I)[0].rstrip(' ,;')
        if index+1 < len(matches):
            join = _JOIN.search(label)
            if not join:
                return []  # Ambiguous grammar, not a sum of object categories.
            label = label[:join.start()].strip()
        if not label or _BUDGET.match(label):
            return []
        number = int(match[1])
        if not 1 <= number <= 10000:
            raise ValueError('Each category target must be 1–10000')
        aliases = [label, *re.findall(r'\(([^()]+)\)', label)]
        plain = re.sub(r'\s*\([^()]+\)', '', label).strip()
        if plain and plain not in aliases:
            aliases.append(plain)
        categories.append({'id': f'category_{index+1}', 'label': label,
                           'target': number, 'aliases': aliases})
    if len(categories) > 20 or sum(x['target'] for x in categories) > 10000:
        raise ValueError('At most 20 categories and 10000 objects are supported')
    return categories


def normalized(value):
    return ' '.join(unicodedata.normalize('NFKC', str(value)).casefold().split())


def query_category(query, categories):
    text = normalized(query)
    found = [c['id'] for c in categories if any(
        re.search(r'(?<!\w)'+re.escape(normalized(alias))+r'(?!\w)', text)
        for alias in c.get('aliases', [c['label']]))]
    return found[0] if len(found) == 1 else None


def usable_source(text):
    return isinstance(text, str) and len(' '.join(text.split())) >= MIN_SOURCE_CHARS


# Common field semantics, not object categories. Unknown/custom fields remain
# the planner's responsibility; no industry schema is imposed on the data.
_ALIASES = {
    'name': r'назван\w*|наименован\w*|name',
    'type': r'тип\w*|type|category',
    'phone': r'телефон\w*|phone|telephone',
    'email': r'email|e-mail|почт\w*',
    'website': r'сайт\w*|website|web\s*site',
    'address': r'адрес\w*|address', 'city': r'город\w*|city',
    'region': r'регион\w*|region',
}
_REQUIRED = re.compile(r'обязател\w*|required|mandatory|must\s+(?:have|include)', re.I)
_QUALIFIER = (r'если\s+(?:есть|доступ\w*|найд\w*|удаст\w*|получится)|по\s+возможности|при\s+(?:наличии|возможности)|'
              r'необязател\w*|optional|if\s+(?:available|found|possible)|when\s+available')
_OPTIONAL = re.compile(_QUALIFIER, re.I)
# Sentences that enumerate the attributes the user wants collected per object.
_COLLECT = re.compile(r'\b(?:собер\w*|собрат\w*|укаж\w*|включ\w*|collect|gather|include|provide)\b', re.I)


def field_requirements(task, result):
    required = list(dict.fromkeys(result['required_fields']))
    optional = list(dict.fromkeys(result.get('optional_fields', [])))
    roles = result.get('field_roles', {})
    if not isinstance(roles,dict) or any(not isinstance(k,str) or not isinstance(v,str) for k,v in roles.items()):
        raise ValueError('field_roles must map field paths to semantic role strings')
    def role(path):
        key=path.removeprefix('data.')
        return key if key in set(_ALIASES)|{'phone_scope','contact_scope','source_url'} else roles.get(path,key)
    explicit_required, explicit_optional = set(), set()

    def keys_in(text):
        return {key for key, pattern in _ALIASES.items() if re.search(r'\b(?:'+pattern+r')\b', text, re.I)}

    requested = set()
    for clause in re.split(r'[.!?\n;]', task):
        # Split around a new independently qualified clause, preserving lists
        # such as "email и сайт — если есть".
        clauses = re.split(r',\s*(?=[^,]{0,55}(?:обязател|'+_QUALIFIER+'))', clause, flags=re.I)
        if _COLLECT.search(clause):
            requested |= keys_in(clause)
        for index, part in enumerate(clauses):
            keys = keys_in(part)
            if _OPTIONAL.search(part):
                if not keys and index:
                    # "..., официальный сайт и email, если найден": a comma-separated
                    # trailing qualifier belongs to the last listed item only.
                    tail = re.split(r'\s+(?:и|and)\s+', clauses[index-1].rsplit(',', 1)[-1])[-1]
                    keys = keys_in(tail)
                explicit_optional.update(keys)
            elif _REQUIRED.search(part):explicit_required.update(keys)
    if not explicit_required:
        # No stated mandatory subset: attributes the user asked to collect for
        # each object stay mandatory unless explicitly qualified as optional.
        for key in sorted(requested - explicit_optional):
            path = next((p for p in required+optional if role(p)==key), 'data.'+key)
            if path not in required:required.append(path)
            if path in optional:optional.remove(path)
    for path in list(required):
        key = role(path)
        optional_by_text = key in explicit_optional and key not in explicit_required
        # A specifically mandatory subset must not make every requested
        # enrichment field mandatory. Identity fields are intrinsic to matching.
        optional_by_subset = bool(explicit_required) and key in _ALIASES and key not in explicit_required | {'name', 'type'}
        technical = key in {'phone_scope', 'contact_scope', 'source_url'} and key not in task
        if optional_by_text or optional_by_subset or technical or path in optional:
            required.remove(path)
            if path not in optional:optional.append(path)
    for key in explicit_required:
        path = next((p for p in required+optional if role(p)==key),'data.'+key)
        if path not in required:required.append(path)
        if path in optional:optional.remove(path)
    if not required:
        raise ValueError('At least one required identity/value field is needed')
    return required, optional


def normalize_required_types(types):
    """Types the task explicitly names without per-type counts (e.g. "5 objects of
    two types: A and B"). Each must be represented by >=1 verified object; this is
    a coverage floor, never an invented quota split. Fewer than two is no constraint."""
    if types in (None, []):
        return []
    if not isinstance(types, list) or len(types) > 10 or any(not isinstance(t, dict) for t in types):
        raise ValueError('required_types must be a list of at most 10 objects')
    result, seen = [], set()
    for index, entry in enumerate(types, 1):
        label = entry.get('label')
        if not isinstance(label, str) or not 1 <= len(label.strip()) <= 120:
            raise ValueError('Each required type needs a short label')
        aliases = entry.get('aliases', [])
        if not isinstance(aliases, list) or len(aliases) > 10 or any(not isinstance(a, str) or not 1 <= len(a.strip()) <= 120 for a in aliases):
            raise ValueError('required type aliases must be short strings')
        key = normalized(label)
        if key in seen:
            raise ValueError('required_types labels must be distinct')
        seen.add(key)
        label = label.strip()
        plain = re.sub(r'\s*\([^()]+\)', '', label).strip()
        result.append({'id': f'type_{index}', 'label': label,
                       'aliases': list(dict.fromkeys(
                           [label, plain, *re.findall(r'\(([^()]+)\)', label), *[a.strip() for a in aliases]]))
                       if plain else [label]})
    return result if len(result) >= 2 else []


_NUMBER_WORDS = {
    'двух': 2, 'двум': 2, 'два': 2, 'две': 2, 'трех': 3, 'трёх': 3, 'три': 3, 'четырех': 4, 'четырёх': 4,
    'четыре': 4, 'пяти': 5, 'пять': 5, 'two': 2, 'three': 3, 'four': 4, 'five': 5,
}
_TYPE_COUNT = re.compile(
    r'(?<!\w)(\d{1,2}|' + '|'.join(_NUMBER_WORDS) + r')\s+(?:различн\w+\s+|разн\w+\s+|distinct\s+|different\s+)?'
    r'(?:тип\w*|вид\w*|категор\w*|types?|kinds?|categor\w+)(?!\w)', re.I)


def declared_type_count(task):
    """How many object types the request itself says it contains ("двух типов",
    "three kinds"), or 0. Generic grammar only: a number next to a type word."""
    match = _TYPE_COUNT.search(task or '')
    if not match:
        return 0
    word = match[1].casefold()
    number = int(word) if word.isdigit() else _NUMBER_WORDS[word]
    return number if 2 <= number <= 10 else 0


def type_matches(value, entry):
    text = normalized(value) if isinstance(value, (str, int)) else ''
    return bool(text) and any(
        re.search(r'(?<!\w)'+re.escape(normalized(alias))+r'(?!\w)', text) for alias in entry['aliases'])


def type_coverage(plan, records):
    """Unique verified records per required type (a record counts for at most one)."""
    types = (plan or {}).get('required_types') or []
    return [{**entry, 'confirmed': sum(
        1 for record in records
        if [t['id'] for t in types if type_matches((record.get('data') or {}).get('type'), t)] == [entry['id']])}
        for entry in types]


def interleave_by_type(queries, types):
    """Round-robin the planned queries across required types so one type's
    queries cannot all run before another type has been searched at all."""
    if not types or not isinstance(queries, list):
        return queries
    buckets = {t['id']: [] for t in types}
    rest = []
    for query in queries:
        found = [t['id'] for t in types if type_matches(query, t)]
        (buckets[found[0]] if len(found) == 1 else rest).append(query)
    ordered = []
    while any(buckets.values()):
        for bucket in buckets.values():
            if bucket:
                ordered.append(bucket.pop(0))
    return ordered + rest


MIN_ROUTED_SEARCHES = 30


def router_default_limits(target):
    """The budgets the Telegram router derives from a bare count (no stated budget)."""
    return {'searches': min(50, max(5, target*2)), 'reads': min(1000, max(12, target*12)),
            'attempts': min(1500, max(18, target*18)), 'analysis': min(1500, max(20, target*15)),
            'concurrency': 1}


def effective_limits(target, limits):
    """A request carrying exactly the router's formula budgets never stated a budget
    of its own. Reading must then continue until every collected page is read or
    the target is met, so the read/attempt/analysis caps fall back to the server
    defaults (the queue is bounded by the search budget, which is raised to a
    workable minimum). Any other explicit budget is respected unchanged."""
    if limits and isinstance(target, int) and limits == router_default_limits(target):
        return {'searches': max(limits['searches'], MIN_ROUTED_SEARCHES), 'concurrency': limits['concurrency']}
    return limits


def target_reached(status):
    categories = status.get('categories') or []
    coverage_ok = all(t['confirmed'] >= 1 for t in status.get('type_coverage') or [])
    return coverage_ok and (all(c['confirmed'] >= c['target'] for c in categories)
                            if categories else status['verified'] >= status['target'])


def progress_text(status):
    total = f"{status['verified']}/{status['target']}"
    if status.get('categories'):
        total += '; '+ '; '.join(f"{c['label'][:80]}: {c['confirmed']}/{c['target']}" for c in status['categories'])
    if status.get('type_coverage'):
        total += '; '+ '; '.join(f"{t['label'][:80]}: {t['confirmed']}" for t in status['type_coverage'])
    return total


def _labels(plan, paths):
    labels = (plan or {}).get('field_labels') or {}
    return [labels.get(p) if isinstance(labels.get(p), str) and labels.get(p) else p.removeprefix('data.') for p in paths]


def plan_summary_text(rid, plan, russian):
    """What the user asked for vs. what will be treated as mandatory, said up front."""
    required = _labels(plan, plan.get('required_fields') or [])
    optional = _labels(plan, plan.get('optional_fields') or [])
    types = [t['label'] for t in plan.get('required_types') or []]
    notes = plan.get('requirement_notes')
    if russian:
        lines = [f"UDC {rid}. План сбора составлен.",
                 'Обязательные поля (объект не засчитывается без подтверждения): ' + ', '.join(required) + '.']
        if optional:
            lines.append('Необязательные (по возможности, их отсутствие не блокирует результат): ' + ', '.join(optional) + '.')
        if types:
            lines.append('Нужен минимум один подтверждённый объект каждого типа: ' + ', '.join(types) + '.')
        if notes:
            lines.append('Как понято задание: ' + str(notes)[:400])
        return '\n'.join(lines)
    lines = [f"UDC {rid}. Collection plan ready.",
             'Mandatory fields (an object is not counted without confirmation): ' + ', '.join(required) + '.']
    if optional:
        lines.append('Optional (best effort, missing values do not block the result): ' + ', '.join(optional) + '.')
    if types:
        lines.append('At least one confirmed object of each type is required: ' + ', '.join(types) + '.')
    if notes:
        lines.append('How the request was read: ' + str(notes)[:400])
    return '\n'.join(lines)


def completion_detail(plan, records, russian):
    """Plain statement of what 'confirmed' covered and which other fields are filled."""
    from app.fact_verification import _resolve_field_path
    required = (plan or {}).get('required_fields') or []
    if not required:
        return ''  # No plan was ever made: say nothing rather than an empty list.
    others = [p for p in dict.fromkeys(((plan or {}).get('optional_fields') or []))]
    def filled(path):
        count = 0
        for record in records:
            try:
                if _resolve_field_path(record.get('data') or {}, path) not in (None, '', [], {}):
                    count += 1
            except ValueError:
                pass
        return count
    total = len(records)
    pairs = ', '.join(f"{label}: {filled(path)}/{total}" for label, path in zip(_labels(plan, others), others))
    req = ', '.join(_labels(plan, required))
    if russian:
        text = f" Подтверждены только обязательные поля ({req})."
        if pairs:
            text += f" Необязательные поля заполнены: {pairs}."
        return text
    text = f" Only the mandatory fields were confirmed ({req})."
    if pairs:
        text += f" Optional fields filled: {pairs}."
    return text
