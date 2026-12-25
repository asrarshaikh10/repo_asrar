import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dq_rules import (
    is_valid_cpt_code,
    is_valid_email,
    is_valid_patient_id,
    normalize_phone_e164_us,
    null_if_sentinel,
)


def test_null_if_sentinel():
    for token in [None, "", "  ", "NULL", "n/a", "na", "none", "-"]:
        assert null_if_sentinel(token) is None
    assert null_if_sentinel("  PAT-00001 ") == "PAT-00001"


def test_phone_normalization():
    assert normalize_phone_e164_us("(415) 555-1234") == "+1-415-555-1234"
    assert normalize_phone_e164_us("415.555.1234") == "+1-415-555-1234"
    assert normalize_phone_e164_us("14155551234") == "+1-415-555-1234"
    assert normalize_phone_e164_us("0000000000") is None
    assert normalize_phone_e164_us("12345") is None
    assert normalize_phone_e164_us("call-me") is None


def test_email_validation():
    assert is_valid_email("  Alice.Smith@EXAMPLE.com ") is True
    assert is_valid_email("bad..email@example.com") is False
    assert is_valid_email("user_at_example.com") is False
    assert is_valid_email("@example.com") is False
    assert is_valid_email("N/A") is False


def test_patient_id_and_cpt_validation():
    assert is_valid_patient_id("pat-00042") is True
    assert is_valid_patient_id("PAT-42") is False
    assert is_valid_patient_id("NULL") is False
    assert is_valid_cpt_code("99213") is True
    assert is_valid_cpt_code("9921A") is False
    assert is_valid_cpt_code("9921") is False
