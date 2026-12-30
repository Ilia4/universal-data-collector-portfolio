from __future__ import annotations

from typing import Any


VALID_CONTACT_SCOPES = frozenset(
    {"individual", "department", "operator_shared"}
)


def invalid_contact_scope_paths(value: Any, path: str = "data") -> list[str]:
    """Return paths whose explicit contact_scope violates the data contract."""
    problems: list[str] = []

    if isinstance(value, dict):
        for key, item in value.items():
            item_path = f"{path}.{key}"
            if key == "contact_scope" and (
                not isinstance(item, str) or item not in VALID_CONTACT_SCOPES
            ):
                problems.append(item_path)
            problems.extend(invalid_contact_scope_paths(item, item_path))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            problems.extend(
                invalid_contact_scope_paths(item, f"{path}[{index}]")
            )

    return problems


def validate_contact_scopes(value: Any) -> None:
    """Reject invalid explicit scopes while leaving contact-free data universal."""
    problems = invalid_contact_scope_paths(value)
    if not problems:
        return

    fields = ", ".join(problems[:20])
    if len(problems) > 20:
        fields += f" и ещё {len(problems) - 20}"
    allowed = ", ".join(sorted(VALID_CONTACT_SCOPES))
    raise ValueError(
        f"Некорректный contact_scope в {fields}. Допустимые значения: {allowed}"
    )
