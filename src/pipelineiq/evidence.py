"""Verbatim-quote checks for agent evidence: quotes must appear in the source text (whitespace-normalised)."""

from __future__ import annotations

import re

MIN_QUOTE_CHARS = 12
_QUOTE_RE = re.compile(r"\"([^\"]+)\"|“([^”]+)”")
_WS = re.compile(r"\s+")
_MARKUP = re.compile(r"[*_`]")


_QUOTE_MARKS = "\"'“”‘’`"


def normalise(text: str) -> str:
    """Case-insensitive form: markdown emphasis dropped, whitespace collapsed, surrounding quote marks removed."""
    return _WS.sub(" ", _MARKUP.sub("", text)).strip().strip(_QUOTE_MARKS + " ").casefold()


def quotes_in(text: str, min_chars: int = MIN_QUOTE_CHARS) -> list[str]:
    """Double-quoted passages of at least ``min_chars`` characters."""
    found = [a or b for a, b in _QUOTE_RE.findall(text)]
    return [q for q in found if len(q.strip()) >= min_chars]


def is_verbatim(quote: str, *sources: str) -> bool:
    """True when ``quote`` occurs in one of ``sources`` after normalisation."""
    needle = normalise(quote).rstrip(".")
    return bool(needle) and any(needle in normalise(source) for source in sources)
