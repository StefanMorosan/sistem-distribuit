"""Alegerea formatului răspunsului: JSON sau XML (negociere după antetul `Accept`).

Clientul alege formatul datelor returnate (cerința din indicațiile Web Proxy):

    Accept: application/json  (sau lipsă, sau */*)  -> JSON, formatul implicit
    Accept: application/xml   sau text/xml            -> XML
    Accept: text/html (doar formate nesuportate)      -> 406 NOT_ACCEPTABLE

Se respectă calitatea `q`: `Accept: application/json;q=0.5, application/xml` alege XML. La egalitate câștigă JSON.
Răspunsurile negociabile au `Vary: Accept`, ca un cache (gateway-ul) să păstreze separat cele două forme.

Erorile rămân JSON (forma unică din http_common), indiferent de `Accept`.
"""

from __future__ import annotations

import json
from typing import Any, Optional
from xml.etree import ElementTree as ET

JSON = "json"
XML = "xml"
MEDIA_TYPES = {JSON: "application/json", XML: "application/xml"}

_CANDIDATES = {
    "application/json": JSON,
    "application/xml": XML,
    "text/xml": XML,
    "application/*": JSON,
    "text/*": XML,
    "*/*": JSON,
}
_SPECIFICITY = {"application/json": 3, "application/xml": 3, "text/xml": 3, "application/*": 2, "text/*": 2, "*/*": 1}


def preferred_format(accept: Optional[str]) -> Optional[str]:
    """'json' | 'xml' | None (niciun format acceptat de client nu este suportat)."""
    if accept is None or not accept.strip():
        return JSON
    best: Optional[tuple[float, int, int, str]] = None
    for part in accept.split(","):
        pieces = [p.strip() for p in part.split(";")]
        media = pieces[0].lower()
        if media not in _CANDIDATES:
            continue
        q = 1.0
        for param in pieces[1:]:
            if param.lower().startswith("q="):
                try:
                    q = float(param[2:])
                except ValueError:
                    q = 0.0
        if q <= 0:
            continue
        fmt = _CANDIDATES[media]
        rank = (q, _SPECIFICITY[media], 1 if fmt == JSON else 0, fmt)
        if best is None or rank > best:
            best = rank
    return best[3] if best else None


def _fill(element: ET.Element, value: Any, item_tag: str) -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            if child is None:
                continue  # câmp absent în JSON = element absent în XML
            sub = ET.SubElement(element, key)
            _fill(sub, child, item_tag if key == "items" else _singular(key))
    elif isinstance(value, list):
        for child in value:
            sub = ET.SubElement(element, item_tag)
            _fill(sub, child, "item")  # elementele listei: <items><order>...</order><order>...</order></items>
    elif isinstance(value, bool):
        element.text = "true" if value else "false"
    else:
        element.text = str(value)


def _singular(tag: str) -> str:
    return tag[:-1] if tag.endswith("s") and len(tag) > 1 else "item"


def to_xml(root: str, data: dict, item_tag: str = "item") -> bytes:
    """dict -> document XML. Numele câmpurilor JSON devin nume de elemente; listele devin elemente repetate.

    Exemplu: to_xml("order", {"orderId": "ORD-1", "amountCents": 1250})
      -> <?xml version='1.0' encoding='utf-8'?><order><orderId>ORD-1</orderId><amountCents>1250</amountCents></order>
    """
    element = ET.Element(root)
    _fill(element, data, item_tag)
    return ET.tostring(element, encoding="utf-8", xml_declaration=True)


def render(data: dict, fmt: str, root: str, item_tag: str = "item") -> tuple[bytes, str]:
    if fmt == XML:
        return to_xml(root, data, item_tag), MEDIA_TYPES[XML]
    return json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8"), MEDIA_TYPES[JSON]
