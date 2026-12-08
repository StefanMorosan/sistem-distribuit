"""Cadrele în format XML (Partea 1): serializare și validare.

Pe socket, un client poate vorbi JSON sau XML. Agentul recunoaște formatul după primul caracter al corpului
(`{` = JSON, `<` = XML) și răspunde în același format. Intern, ambele devin același dicționar Python,
deci rutarea și stocarea nu depind de format.

Forma XML păstrează tipurile prin atributul `type` (altfel `1250` și `"1250"` ar arăta la fel):

    <frame>
      <op>publish</op>
      <message>
        <messageId>6f1c2a3e-…</messageId>
        <correlationId>corr-42</correlationId>
        <messageType>order.created</messageType>
        <schemaVersion type="int">1</schemaVersion>
        <occurredAt>2026-12-09T10:00:00.000Z</occurredAt>
        <payload type="object">
          <orderId>ORD-1</orderId>
          <amountCents type="int">1250</amountCents>
          <tags type="list"><item>vip</item></tags>
        </payload>
      </message>
    </frame>

Fără `type`: element cu copii = obiect, element fără copii = text. Tipuri: object, list, int, float, bool, null, str.

Parsarea folosește modelul DOM (ElementTree construiește tot arborele în memorie), potrivit pentru cadre mici
(maximum 1 MiB). Validarea structurii (rădăcina `<frame>`, tipuri cunoscute, valori convertibile, nume duplicate)
se face aici; validarea mesajului (câmpuri obligatorii, subiect, UTC) este aceeași ca pentru JSON (`envelope.py`).
Entitățile externe nu sunt rezolvate de parserul expat din Python, iar dimensiunea cadrului este limitată.
"""

from __future__ import annotations

import re
from typing import Any
from xml.etree import ElementTree as ET

ROOT = "frame"
_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_.-]*$")
MAX_DEPTH = 32


class XmlFrameError(ValueError):
    """Cadru XML invalid (sintaxă sau structură)."""


def _put(parent: ET.Element, name: str, value: Any) -> None:
    if not _NAME.match(name) or name.lower().startswith("xml"):
        raise XmlFrameError(f"numele '{name}' nu poate fi element XML")
    element = ET.SubElement(parent, name)
    _fill(element, value)


def _fill(element: ET.Element, value: Any) -> None:
    if value is None:
        element.set("type", "null")
    elif isinstance(value, bool):
        element.set("type", "bool")
        element.text = "true" if value else "false"
    elif isinstance(value, int):
        element.set("type", "int")
        element.text = str(value)
    elif isinstance(value, float):
        element.set("type", "float")
        element.text = repr(value)
    elif isinstance(value, str):
        element.text = value
    elif isinstance(value, dict):
        element.set("type", "object")
        for key, child in value.items():
            _put(element, str(key), child)
    elif isinstance(value, (list, tuple)):
        element.set("type", "list")
        for child in value:
            item = ET.SubElement(element, "item")
            _fill(item, child)
    else:
        raise XmlFrameError(f"tip nesuportat în XML: {type(value).__name__}")


def dumps(frame: dict) -> bytes:
    root = ET.Element(ROOT)
    for key, value in frame.items():
        _put(root, key, value)
    return ET.tostring(root, encoding="utf-8")


def _read(element: ET.Element, depth: int) -> Any:
    if depth > MAX_DEPTH:
        raise XmlFrameError("structură prea adâncă")
    kind = element.get("type")
    children = list(element)
    text = element.text or ""
    if kind is None:
        kind = "object" if children else "str"
    if kind in ("object", "list"):
        if text.strip():
            raise XmlFrameError(f"<{element.tag}> de tip {kind} nu poate conține text")
        if kind == "list":
            if any(child.tag != "item" for child in children):
                raise XmlFrameError(f"elementele listei <{element.tag}> trebuie să fie <item>")
            return [_read(child, depth + 1) for child in children]
        result: dict = {}
        for child in children:
            if child.tag in result:
                raise XmlFrameError(f"elementul <{child.tag}> apare de două ori în <{element.tag}>")
            result[child.tag] = _read(child, depth + 1)
        return result
    if children:
        raise XmlFrameError(f"<{element.tag}> de tip {kind} nu poate avea elemente copil")
    try:
        if kind == "str":
            return text
        if kind == "int":
            return int(text.strip())
        if kind == "float":
            return float(text.strip())
        if kind == "bool":
            if text.strip() not in ("true", "false"):
                raise ValueError(text)
            return text.strip() == "true"
        if kind == "null":
            return None
    except ValueError:
        raise XmlFrameError(f"<{element.tag}>: valoarea '{text[:40]}' nu este de tipul {kind}") from None
    raise XmlFrameError(f"<{element.tag}>: tip necunoscut '{kind}'")


def loads(data: bytes) -> dict:
    try:
        root = ET.fromstring(data)
    except ET.ParseError as exc:
        raise XmlFrameError(f"XML invalid: {exc}") from None
    if root.tag != ROOT:
        raise XmlFrameError(f"rădăcina trebuie să fie <{ROOT}>, nu <{root.tag}>")
    if root.get("type") not in (None, "object"):
        raise XmlFrameError(f"<{ROOT}> trebuie să fie un obiect")
    value = _read(root, 0) if list(root) else {}
    if not isinstance(value, dict):
        raise XmlFrameError(f"<{ROOT}> trebuie să fie un obiect")
    return value
