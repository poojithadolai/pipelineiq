from pathlib import Path

import polars as pl
import pytest

from pipelineiq.masking import MaskingGate, PiiPolicy, load_known_entities

ROOT = Path(__file__).resolve().parents[1]
PACK = ROOT / "rulepacks" / "utilities_smart_meter"

MASTER = (
    "customer_id,full_name,address_line,city,postcode,email,phone_number\n"
    'CUST0001,Jake Davies,"Flat 19C, Grace Path",Alexandramouth,S5B 8HU,hughgreen@example.net,(0114)4960759\n'
    "CUST0002,Hugh Bryan-Coleman,32 Nicholas Walk,North Victoria,EH0 5SP,holly26@example.com,+44(0)1632 960090\n"
)


@pytest.fixture(scope="module")
def gate(tmp_path_factory: pytest.TempPathFactory) -> MaskingGate:
    master = tmp_path_factory.mktemp("ref") / "customer_master.csv"
    master.write_text(MASTER, encoding="utf-8")
    return MaskingGate.from_rule_pack(PACK, {"customer_master.csv": master})


def test_policy_marks_sensitive_columns() -> None:
    policy = PiiPolicy.from_yaml(PACK / "pii_policy.yaml")
    for column in ("full_name", "address_line", "city", "postcode", "email", "phone_number", "ReadBy", "Notes"):
        assert policy.rule_for(column) is not None
    assert policy.rule_for("MeterID") is None


def test_known_entities_come_from_customer_master(tmp_path: Path) -> None:
    master = tmp_path / "customer_master.csv"
    master.write_text(MASTER, encoding="utf-8")
    known = load_known_entities(PiiPolicy.from_yaml(PACK / "pii_policy.yaml"), {"customer_master.csv": master})
    assert "Jake Davies" in known["PERSON"] and "S5B 8HU" in known["UK_POSTCODE"]


def test_site_note_is_masked(gate: MaskingGate) -> None:
    result = gate.mask_text("Meter at 12 High Street, Leeds; customer Mr John Smith present")
    assert "High Street" not in result.text and "John Smith" not in result.text
    assert "<STREET_ADDRESS>" in result.text and "<PERSON>" in result.text
    assert result.entity_counts["STREET_ADDRESS"] == 1


@pytest.mark.parametrize(
    ("text", "entity", "secret"),
    [
        ("Please call 0113 496 0123 tomorrow", "PHONE_NUMBER", "496 0123"),
        ("Contact +44 7700 900123 after 5pm", "PHONE_NUMBER", "900123"),
        ("Email jo.bloggs@example.org for access", "EMAIL_ADDRESS", "jo.bloggs"),
        ("Postcode LS1 4AP checked", "UK_POSTCODE", "LS1 4AP"),
        ("Visited 221 Baker Street today", "STREET_ADDRESS", "Baker"),
        ("Spoke to Mrs Anne Walker", "PERSON", "Walker"),
    ],
)
def test_entity_types(gate: MaskingGate, text: str, entity: str, secret: str) -> None:
    result = gate.mask_text(text)
    assert secret not in result.text
    assert result.entity_counts.get(entity, 0) >= 1


def test_known_customer_entities_are_masked(gate: MaskingGate) -> None:
    text = "Left at Flat 19C, Grace Path, Alexandramouth. Phone (0114)4960759, hugh: hughgreen@example.net"
    result = gate.mask_text(text)
    for secret in ("Grace Path", "Alexandramouth", "4960759", "hughgreen"):
        assert secret not in result.text
    assert result.entity_counts["CITY"] == 1


def test_harmless_text_is_unchanged(gate: MaskingGate) -> None:
    for text in ("Seal intact.", "2013-03-27 00:30:00.0000000", " 0.093 ", "kWh"):
        assert gate.mask_text(text) == gate.mask_text(text)
        assert gate.mask_text(text).text == text and not gate.mask_text(text).entity_counts


def test_mask_value_uses_column_policy(gate: MaskingGate) -> None:
    assert gate.mask_value("Dr Stanley Brown", "ReadBy").text == "<PERSON>"
    assert gate.mask_value("Alexandramouth", "city").entity_counts == {"CITY": 1}
    assert gate.mask_value(None, "ReadBy").text is None
    assert gate.mask_value("  ", "ReadBy").text == "  "
    assert gate.mask_value("Mr John Smith present", "Notes").text.endswith("present")
    assert "John Smith" not in gate.mask_value("Mr John Smith present", "Notes").text


def test_mask_table_sample_masks_and_counts(gate: MaskingGate) -> None:
    df = pl.DataFrame(
        {
            "ReadBy": ["Bethany Moore", "Barry Dixon"],
            "Notes": ["call 0113 496 0123", None],
            "RegisterKWh": ["100.5", "101.0"],
            "record_ref": ["f.xlsx|row=1", "f.xlsx|row=2"],
        }
    )
    sample = gate.mask_table_sample(df, n=1)
    assert len(sample.rows) == 1
    row = sample.rows[0]
    assert row["ReadBy"] == "<PERSON>" and "496" not in row["Notes"]
    assert row["RegisterKWh"] == "100.5" and row["record_ref"] == "f.xlsx|row=1"
    assert sample.entity_counts["PERSON"] == 1 and sample.entity_counts["PHONE_NUMBER"] == 1


def test_missing_known_entity_source_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        MaskingGate.from_rule_pack(PACK, {})


def test_gate_is_driven_by_the_pack_policy_not_by_code() -> None:
    fixtures = ROOT / "tests" / "fixtures"
    gate = MaskingGate.from_rule_pack(
        fixtures / "rulepacks" / "telecom_min", {"subscribers.csv": fixtures / "telecom" / "subscribers.csv"}
    )
    assert gate.is_sensitive("subscriber_name") and not gate.is_sensitive("full_name")
    assert gate.mask_text("Please ring Ann Lee back").text == "Please ring <PERSON> back"
    assert gate.mask_value("anything", "subscriber_name").text == "<PERSON>"


def test_ner_hit_made_of_pack_vocabulary_is_not_personal(gate: MaskingGate) -> None:
    # A capitalised schema noun at the start of a note is not a name; real names around it are still masked.
    assert gate.mask_text("Meter box locked, key held by caretaker.").text == "Meter box locked, key held by caretaker."
    assert "Alan Blake" not in (gate.mask_text("Meter faulty, spoke to Alan Blake on site.").text or "")


def test_pack_vocabulary_comes_from_entity_and_field_names() -> None:
    from pipelineiq.masking import pack_vocabulary

    words = pack_vocabulary(ROOT / "tests" / "fixtures" / "rulepacks" / "telecom_min")
    assert words and all(w.islower() and w.isalpha() for w in words)
    assert pack_vocabulary(ROOT / "no_such_pack") == set()


class _NerStub:
    """A name detector that flags every capitalised-looking token and id as a statistical PERSON hit."""

    def __init__(self, spans: list[str]) -> None:
        self.spans = spans

    def analyze(self, text: str, language: str, entities: list[str], score_threshold: float) -> list:
        from presidio_analyzer import RecognizerResult

        found = []
        for span in self.spans:
            at = text.find(span)
            if at >= 0:
                found.append(RecognizerResult("PERSON", at, at + len(span), 0.85,
                                              recognition_metadata={"recognizer_name": "SpacyRecognizer"}))
        return found


def _stub_gate(spans: list[str], identifiers: tuple[str, ...] = ()) -> MaskingGate:
    return MaskingGate(PiiPolicy.from_yaml(PACK / "pii_policy.yaml"), analyzer=_NerStub(spans), identifiers=identifiers)


@pytest.mark.parametrize("ident", ["T03", "C012", "D05", "S001", "T3"])
def test_platform_ids_flagged_as_a_name_are_not_masked(ident: str) -> None:
    text = f"{ident} voltage timestamps already identify interval starts"
    assert _stub_gate([ident]).mask_text(text).text == text


def test_pack_rule_and_entity_ids_flagged_as_a_name_are_not_masked() -> None:
    text = "rule energy_present fired on meter_reading"
    gate = _stub_gate(["energy_present", "meter_reading"], ("energy_present", "meter_reading"))
    assert gate.mask_text(text).text == text
    assert _stub_gate(["energy_present"]).mask_text(text).text == "rule <PERSON> fired on meter_reading"  # unknown id


def test_real_names_are_still_masked_next_to_ids() -> None:
    gate = _stub_gate(["D05", "Alan Blake", "Alan Blake D05"], ("energy_present",))
    assert gate.mask_text("D05 noted by Alan Blake").text == "D05 noted by <PERSON>"
    assert _stub_gate(["D05 Alan Blake"]).mask_text("D05 Alan Blake called").text == "<PERSON> called"  # mixed span


def test_pack_identifiers_come_from_rules_entities_and_reason_codes() -> None:
    from pipelineiq.masking import pack_identifiers

    ids = pack_identifiers(PACK)
    assert {"energy_present", "meter_reading", "missing_value"} <= ids
    assert pack_identifiers(ROOT / "no_such_pack") == set()


def test_the_real_detector_keeps_ids_and_still_masks_a_person(gate: MaskingGate) -> None:
    out = gate.mask_text("D05 voltage timestamps and T03 C012 S001; rule energy_present; call Alan Blake").text
    assert out.startswith("D05 voltage timestamps and T03 C012 S001; rule energy_present") and "Alan Blake" not in out
