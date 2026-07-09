from __future__ import annotations

import re

_YEAR_RE = re.compile(r"\((\d{4})\)\s*$")
_TITLE_YEAR_RE = re.compile(r"\s*\(\d{4}\)\s*$")


def parse_release_year(title: str) -> int | None:
    match = _YEAR_RE.search(title or "")
    return int(match.group(1)) if match else None


def normalize_title(title: str) -> str:
    return _TITLE_YEAR_RE.sub("", title or "").strip()
