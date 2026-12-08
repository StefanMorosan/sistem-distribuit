"""Încadrarea mesajelor pe socket TCP (Partea 1).

TCP transmite un flux de octeți, nu mesaje. Ca receptorul să știe unde se termină un mesaj, fiecare cadru este:

    4 octeți: lungimea corpului (întreg fără semn, big-endian)
    N octeți: corpul, în UTF-8: un obiect JSON (`{...}`) sau un document XML (`<frame>...</frame>`)

Formatul se recunoaște după primul caracter al corpului; agentul răspunde în formatul în care a primit cererea.
Avantaj față de „un mesaj pe linie”: corpul poate conține orice caracter, iar un corp invalid nu strică
granița cadrului următor — agentul răspunde cu eroare și continuă să citească pe aceeași conexiune.
Un cadru mai mare de MAX_FRAME închide conexiunea (protecție de memorie).
"""

from __future__ import annotations

import json
import socket
import struct
from typing import Optional

from sds.msgbroker import xmlcodec

HEADER = struct.Struct(">I")
MAX_FRAME = 1024 * 1024
JSON = "json"
XML = "xml"


class FrameTooLarge(Exception):
    pass


class BadFrame(Exception):
    """Corpul cadrului nu este un obiect JSON / XML valid. Granița cadrelor rămâne corectă, conexiunea continuă."""

    def __init__(self, message: str, fmt: str = JSON) -> None:
        super().__init__(message)
        self.fmt = fmt


def encode(obj: dict, fmt: str = JSON) -> bytes:
    if fmt == XML:
        body = xmlcodec.dumps(obj)
    else:
        body = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(body) > MAX_FRAME:
        raise FrameTooLarge(f"cadru de {len(body)} octeți, maximul este {MAX_FRAME}")
    return HEADER.pack(len(body)) + body


def decode(body: bytes) -> tuple[dict, str]:
    stripped = body.lstrip()
    if stripped.startswith(b"<"):
        try:
            return xmlcodec.loads(body), XML
        except xmlcodec.XmlFrameError as exc:
            raise BadFrame(str(exc), XML) from None
    try:
        obj = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BadFrame(str(exc)) from None
    if not isinstance(obj, dict):
        raise BadFrame("corpul cadrului nu este un obiect JSON")
    return obj, JSON


def _read_exact(sock: socket.socket, count: int) -> Optional[bytes]:
    chunks = bytearray()
    while len(chunks) < count:
        chunk = sock.recv(count - len(chunks))
        if not chunk:
            if chunks:
                raise ConnectionError("conexiunea s-a închis în mijlocul unui cadru")
            return None
        chunks.extend(chunk)
    return bytes(chunks)


def read_raw(sock: socket.socket) -> Optional[bytes]:
    """Citește corpul unui cadru. None = conexiunea s-a închis curat între cadre."""
    header = _read_exact(sock, HEADER.size)
    if header is None:
        return None
    (length,) = HEADER.unpack(header)
    if length > MAX_FRAME:
        raise FrameTooLarge(f"cadru anunțat de {length} octeți, maximul este {MAX_FRAME}")
    body = _read_exact(sock, length) if length else b""
    if body is None:
        raise ConnectionError("conexiunea s-a închis în mijlocul unui cadru")
    return body


def read_frame(sock: socket.socket) -> Optional[dict]:
    """Citește și decodează un cadru (JSON sau XML)."""
    body = read_raw(sock)
    return None if body is None else decode(body)[0]
