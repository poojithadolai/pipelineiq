"""Masking gate: PII is replaced by placeholders (``<PERSON>``) before any text reaches an LLM.

Detection combines Microsoft Presidio (PERSON, PHONE_NUMBER, EMAIL_ADDRESS), custom UK
postcode / street-address / titled-name recognizers, and a known-entity recognizer built at
run time from the files the pack's policy names. A column-level policy (``pii_policy.yaml``) replaces whole
values in sensitive columns and scans free-text columns.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl
import yaml

from pipelineiq.readers import LINEAGE_COLUMNS, read_source

DEFAULT_ENTITIES = ("PERSON", "PHONE_NUMBER", "EMAIL_ADDRESS", "UK_POSTCODE", "STREET_ADDRESS", "CITY")
MIN_SCORE = 0.5
_IGNORED_NER_LABELS = (
    "CARDINAL", "DATE", "TIME", "MONEY", "PERCENT", "QUANTITY", "ORDINAL", "NORP", "FAC", "ORG", "GPE",
    "LOC", "PRODUCT", "EVENT", "WORK_OF_ART", "LAW", "LANGUAGE",
)

_STREET_SUFFIXES = (
    "Street|Road|Avenue|Lane|Close|Drive|Walk|Path|Way|Court|Place|Gardens|Terrace|Crescent|Grove|"
    "Square|Hill|Row|Mews|Park|Rise|View|Green|Mill|Mills|Meadow|Manor|Orchard"
)
_STREET_ADDRESS_RE = (
    r"\b(?:(?:Flat|Apartment|Studio|Unit)\s+\w+,\s*)?\d{1,4}[A-Za-z]?\s+"
    rf"(?:[A-Z][A-Za-z'-]+\s+){{1,3}}(?:{_STREET_SUFFIXES})\b"
)
_UK_POSTCODE_RE = r"\b[A-Za-z]{1,2}\d[A-Za-z\d]?\s?\d[A-Za-z]{2}\b"
_UK_PHONE_RE = (
    r"(?<![\w.])(?:\+44\s?\(?0?\)?\s?\d{2,4}[\s-]?\d{3,4}[\s-]?\d{0,4}|\(?0\d{2,4}\)?[\s-]?\d{3,4}[\s-]?\d{3,4})(?![\w.])"
)
_TITLED_NAME_RE = r"\b(?:Mr|Mrs|Ms|Miss|Mx|Dr|Prof)\.?\s+[A-Z][a-z]+(?:[ -][A-Z][a-z]+)*"


def _is_statistical(result: Any) -> bool:
    """spaCy NER hits are the least precise, so rule-based recognizers win on overlaps."""
    metadata = result.recognition_metadata or {}
    return "spacy" in str(metadata.get("recognizer_name", "")).lower()


@dataclass(frozen=True)
class MaskResult:
    """Masked text (None stays None) and the number of entities replaced, per entity type."""

    text: str | None
    entity_counts: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class MaskedSample:
    """Masked sample rows and the entities replaced while masking them."""

    rows: list[dict[str, str | None]]
    entity_counts: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class KnownEntitySource:
    """A source file whose columns hold known entity values, e.g. ``{PERSON: [full_name]}``."""

    file: str
    columns: dict[str, list[str]]


@dataclass(frozen=True)
class PiiPolicy:
    """Policy from ``pii_policy.yaml``: sensitive-column rules and known-entity sources."""

    columns: dict[str, dict[str, str]]
    entities: tuple[str, ...] = DEFAULT_ENTITIES
    known_sources: tuple[KnownEntitySource, ...] = ()

    @classmethod
    def from_yaml(cls, path: str | Path) -> PiiPolicy:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
        columns = {name: dict(rule) for name, rule in (raw.get("columns") or {}).items()}
        sources = tuple(
            KnownEntitySource(item["file"], {k: list(v) for k, v in (item.get("columns") or {}).items()})
            for item in raw.get("known_entity_sources") or []
        )
        return cls(columns, tuple(raw.get("entities") or DEFAULT_ENTITIES), sources)

    def rule_for(self, column: str) -> dict[str, str] | None:
        """Masking rule for ``column`` (case-insensitive), or None if not sensitive."""
        lowered = column.lower()
        for name, rule in self.columns.items():
            if name.lower() == lowered and rule.get("action") == "mask":
                return rule
        return None


def load_known_entities(policy: PiiPolicy, files: Mapping[str, str | Path]) -> dict[str, list[str]]:
    """Collect known entity values from the policy's sources; ``files`` maps file name to path.

    A missing file or column raises, because silently skipping it would weaken masking.
    """
    values: dict[str, set[str]] = {}
    for source in policy.known_sources:
        if source.file not in files:
            raise FileNotFoundError(f"PII policy source file {source.file!r} is not available")
        tables = read_source(files[source.file]).values()
        for entity, columns in source.columns.items():
            for column in columns:
                found = [t[column] for t in tables if column in t.columns]
                if not found:
                    raise ValueError(f"PII policy column {column!r} not found in {source.file}")
                for series in found:
                    values.setdefault(entity, set()).update(
                        v.strip() for v in series.drop_nulls().to_list() if v and v.strip()
                    )
    return {entity: sorted(vals, key=len, reverse=True) for entity, vals in values.items()}


def _build_analyzer(entities: Iterable[str], known: Mapping[str, list[str]]) -> Any:
    from presidio_analyzer import AnalyzerEngine, Pattern, PatternRecognizer, RecognizerRegistry
    from presidio_analyzer.nlp_engine import NlpEngineProvider
    from presidio_analyzer.predefined_recognizers import PhoneRecognizer

    nlp_engine = NlpEngineProvider(
        nlp_configuration={
            "nlp_engine_name": "spacy",
            "models": [{"lang_code": "en", "model_name": "en_core_web_sm"}],
            "ner_model_configuration": {
                "model_to_presidio_entity_mapping": {"PERSON": "PERSON"},
                "labels_to_ignore": list(_IGNORED_NER_LABELS),
            },
        }
    ).create_engine()
    registry = RecognizerRegistry(supported_languages=["en"])
    registry.load_predefined_recognizers(nlp_engine=nlp_engine, languages=["en"])
    registry.remove_recognizer("PhoneRecognizer")
    registry.add_recognizer(PhoneRecognizer(supported_regions=("GB",), supported_language="en"))

    case_sensitive = re.DOTALL | re.MULTILINE

    def pattern_recognizer(name: str, entity: str, regex: str, score: float, flags: int | None = None) -> Any:
        kwargs = {} if flags is None else {"global_regex_flags": flags}
        return PatternRecognizer(
            supported_entity=entity,
            name=name,
            patterns=[Pattern(name, regex, score)],
            supported_language="en",
            **kwargs,
        )

    registry.add_recognizer(pattern_recognizer("UkPostcode", "UK_POSTCODE", _UK_POSTCODE_RE, 0.85))
    registry.add_recognizer(
        pattern_recognizer("StreetAddress", "STREET_ADDRESS", _STREET_ADDRESS_RE, 0.85, case_sensitive)
    )
    registry.add_recognizer(pattern_recognizer("UkPhone", "PHONE_NUMBER", _UK_PHONE_RE, 0.75))
    registry.add_recognizer(pattern_recognizer("TitledName", "PERSON", _TITLED_NAME_RE, 0.8, case_sensitive))
    for entity, values in known.items():
        if values:
            registry.add_recognizer(
                PatternRecognizer(
                    supported_entity=entity,
                    name=f"Known_{entity}",
                    deny_list=list(values),
                    deny_list_score=1.0,
                    supported_language="en",
                )
            )
    return AnalyzerEngine(registry=registry, nlp_engine=nlp_engine, supported_languages=["en"])


def pack_vocabulary(rule_pack_dir: str | Path) -> set[str]:
    """The words of a rule pack's entity and field names (``a_b`` gives ``a`` and ``b``), lower case."""
    path = Path(rule_pack_dir) / "rule_pack.yaml"
    if not path.is_file():
        return set()
    doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    names: list[str] = []
    for entity, body in (doc.get("entities") or {}).items():
        names.append(entity)
        names.extend((body or {}).get("fields") or {})
    return {w for n in names for w in re.split(r"[^A-Za-z]+", str(n).lower()) if len(w) > 2}


PLATFORM_ID = re.compile(r"[TCDS]\d+")  # table, column, decision and signal ids of the pipeline itself


def pack_identifiers(rule_pack_dir: str | Path) -> set[str]:
    """The rule pack's own ids (entity names, rule ids, reason codes), lower case."""
    path = Path(rule_pack_dir) / "rule_pack.yaml"
    if not path.is_file():
        return set()
    doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    reason_codes = doc.get("reason_codes") or {}
    codes = reason_codes if isinstance(reason_codes, dict) else [c.get("code", "") for c in reason_codes]
    ids = [*(doc.get("entities") or {}), *(r.get("id", "") for r in doc.get("rules") or []), *codes]
    return {str(i).lower() for i in ids if i}


def _only_identifiers(span: str, identifiers: frozenset[str]) -> bool:
    """True when every token of ``span`` is a platform id (T03, C012, D05, S001) or one of the pack's own ids."""
    tokens = re.findall(r"[A-Za-z0-9_]+", span)
    return bool(tokens) and all(PLATFORM_ID.fullmatch(t) or t.lower() in identifiers for t in tokens)


def _only_words_of(span: str, vocabulary: frozenset[str]) -> bool:
    words = re.findall(r"[A-Za-z]+", span)
    return bool(words) and all(w.lower() in vocabulary for w in words)


def _trim_placeholders(results: list[Any], text: str, keep: re.Pattern[str]) -> list[Any]:
    """Cut every placeholder out of the detected spans; spans left empty are dropped."""
    spans = [m.span() for m in keep.finditer(text)]
    trimmed: list[Any] = []
    for r in results:
        start, end = r.start, r.end
        for a, b in spans:
            if a <= start < b:
                start = b
            if a < end <= b:
                end = a
        if start < end and text[start:end].strip():
            r.start, r.end = start, end
            trimmed.append(r)
    return trimmed


class MaskingGate:
    """Detects and replaces PII in text, values and table samples."""

    def __init__(
        self,
        policy: PiiPolicy,
        known_entities: Mapping[str, list[str]] | None = None,
        analyzer: Any | None = None,
        vocabulary: Iterable[str] = (),
        identifiers: Iterable[str] = (),
    ) -> None:
        self.policy = policy
        self.entities = tuple(policy.entities)
        # Words of the rule pack's own schema (entity and field names): a statistical (NER) hit made only of such
        # words is a domain noun, not personal data (e.g. a capitalised noun at the start of a note).
        self.vocabulary = frozenset(w.lower() for w in vocabulary)
        # The pack's own ids (rule ids, entity names, reason codes) and the platform's T/C/D/S ids are not people either.
        self.identifiers = frozenset(i.lower() for i in identifiers)
        self._analyzer = analyzer or _build_analyzer(self.entities, known_entities or {})

    @classmethod
    def from_rule_pack(cls, rule_pack_dir: str | Path, files: Mapping[str, str | Path]) -> MaskingGate:
        """Build a gate from ``<rule_pack_dir>/pii_policy.yaml``; ``files`` maps file name to path."""
        policy = PiiPolicy.from_yaml(Path(rule_pack_dir) / "pii_policy.yaml")
        return cls(policy, load_known_entities(policy, files), vocabulary=pack_vocabulary(rule_pack_dir),
                   identifiers=pack_identifiers(rule_pack_dir))

    def is_sensitive(self, column: str) -> bool:
        """True when the policy marks ``column`` as sensitive."""
        return self.policy.rule_for(column) is not None

    def mask_text(self, text: str | None, keep: re.Pattern[str] | None = None) -> MaskResult:
        """Replace every detected entity in ``text`` by ``<ENTITY>``.

        ``keep`` matches platform placeholders (never data): a detection that covers only placeholders is dropped,
        and one that mixes a placeholder with other text is trimmed so the other text is still masked.
        """
        if text is None or not text.strip():
            return MaskResult(text)
        results = self._analyzer.analyze(
            text=text, language="en", entities=list(self.entities), score_threshold=MIN_SCORE
        )
        if keep is not None:
            results = _trim_placeholders(results, text, keep)
        results = [r for r in results if not (_is_statistical(r) and (
            _only_identifiers(text[r.start : r.end], self.identifiers)
            or (self.vocabulary and _only_words_of(text[r.start : r.end], self.vocabulary))))]
        accepted: list[Any] = []
        for r in sorted(results, key=lambda r: (_is_statistical(r), -(r.end - r.start), -r.score, r.start)):
            if all(r.end <= a.start or r.start >= a.end for a in accepted):
                accepted.append(r)
        counts: Counter[str] = Counter()
        out = text
        for r in sorted(accepted, key=lambda r: r.start, reverse=True):
            out = f"{out[: r.start]}<{r.entity_type}>{out[r.end :]}"
            counts[r.entity_type] += 1
        return MaskResult(out, dict(counts))

    def mask_value(self, value: str | None, column: str | None = None) -> MaskResult:
        """Mask one cell: whole-value replacement for sensitive columns, text scan otherwise."""
        rule = self.policy.rule_for(column) if column else None
        if rule and rule.get("entity") and value is not None and value.strip():
            entity = rule["entity"]
            return MaskResult(f"<{entity}>", {entity: 1})
        return self.mask_text(value)

    def mask_table_sample(self, df: pl.DataFrame, n: int = 5) -> MaskedSample:
        """Mask the first ``n`` rows of ``df``; lineage columns are kept as they are."""
        counts: Counter[str] = Counter()
        rows: list[dict[str, str | None]] = []
        for record in df.head(n).iter_rows(named=True):
            row: dict[str, str | None] = {}
            for column, value in record.items():
                if column in LINEAGE_COLUMNS:
                    row[column] = value
                    continue
                masked = self.mask_value(None if value is None else str(value), column)
                row[column] = masked.text
                counts.update(masked.entity_counts)
            rows.append(row)
        return MaskedSample(rows, dict(counts))
