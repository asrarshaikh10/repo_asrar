"""Reusable pure-Python data-quality rules (shared by unit tests & docs)."""

import re

NULL_TOKENS = {"", "NULL", "N/A", "NA", "NONE", "-"}
PATIENT_ID_RE = re.compile(r"^PAT-\d{5}$")
CPT_RE = re.compile(r"^\d{5}$")
EMAIL_RE = re.compile(r"^[a-z0-9._%+-]+@(?:[a-z0-9-]+\.)+[a-z]{2,}$")
REPEATING_10_RE = re.compile(r"^(\d)\1{9}$")


def null_if_sentinel(value: str | None) -> str | None:
    if value is None:
        return None
    trimmed = value.strip()
    if trimmed.upper() in NULL_TOKENS:
        return None
    return trimmed


def normalize_phone_e164_us(value: str | None) -> str | None:
    norm = null_if_sentinel(value)
    if norm is None:
        return None
    digits = re.sub(r"\D", "", norm)
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) != 10 or REPEATING_10_RE.match(digits):
        return None
    return f"+1-{digits[:3]}-{digits[3:6]}-{digits[6:]}"


def is_valid_email(value: str | None) -> bool:
    norm = null_if_sentinel(value)
    if norm is None:
        return False
    lower = norm.lower()
    return bool(EMAIL_RE.match(lower)) and ".." not in lower


def is_valid_patient_id(value: str | None) -> bool:
    norm = null_if_sentinel(value)
    return bool(norm and PATIENT_ID_RE.match(norm.upper()))


def is_valid_cpt_code(value: str | None) -> bool:
    norm = null_if_sentinel(value)
    return bool(norm and CPT_RE.match(norm.upper()))
