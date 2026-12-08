from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Envelope(_message.Message):
    __slots__ = ("message_id", "correlation_id", "message_type", "schema_version", "occurred_at", "payload_json")
    MESSAGE_ID_FIELD_NUMBER: _ClassVar[int]
    CORRELATION_ID_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_TYPE_FIELD_NUMBER: _ClassVar[int]
    SCHEMA_VERSION_FIELD_NUMBER: _ClassVar[int]
    OCCURRED_AT_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_JSON_FIELD_NUMBER: _ClassVar[int]
    message_id: str
    correlation_id: str
    message_type: str
    schema_version: int
    occurred_at: str
    payload_json: str
    def __init__(self, message_id: _Optional[str] = ..., correlation_id: _Optional[str] = ..., message_type: _Optional[str] = ..., schema_version: _Optional[int] = ..., occurred_at: _Optional[str] = ..., payload_json: _Optional[str] = ...) -> None: ...

class PublishRequest(_message.Message):
    __slots__ = ("message", "to")
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    TO_FIELD_NUMBER: _ClassVar[int]
    message: Envelope
    to: str
    def __init__(self, message: _Optional[_Union[Envelope, _Mapping]] = ..., to: _Optional[str] = ...) -> None: ...

class PublishReply(_message.Message):
    __slots__ = ("message_id", "status")
    MESSAGE_ID_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    message_id: str
    status: str
    def __init__(self, message_id: _Optional[str] = ..., status: _Optional[str] = ...) -> None: ...

class SubscribeRequest(_message.Message):
    __slots__ = ("subscriber_id", "topics")
    SUBSCRIBER_ID_FIELD_NUMBER: _ClassVar[int]
    TOPICS_FIELD_NUMBER: _ClassVar[int]
    subscriber_id: str
    topics: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, subscriber_id: _Optional[str] = ..., topics: _Optional[_Iterable[str]] = ...) -> None: ...

class Delivery(_message.Message):
    __slots__ = ("message", "attempt")
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_FIELD_NUMBER: _ClassVar[int]
    message: Envelope
    attempt: int
    def __init__(self, message: _Optional[_Union[Envelope, _Mapping]] = ..., attempt: _Optional[int] = ...) -> None: ...

class AckRequest(_message.Message):
    __slots__ = ("subscriber_id", "message_id")
    SUBSCRIBER_ID_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_ID_FIELD_NUMBER: _ClassVar[int]
    subscriber_id: str
    message_id: str
    def __init__(self, subscriber_id: _Optional[str] = ..., message_id: _Optional[str] = ...) -> None: ...

class NackRequest(_message.Message):
    __slots__ = ("subscriber_id", "message_id", "permanent", "reason")
    SUBSCRIBER_ID_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_ID_FIELD_NUMBER: _ClassVar[int]
    PERMANENT_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    subscriber_id: str
    message_id: str
    permanent: bool
    reason: str
    def __init__(self, subscriber_id: _Optional[str] = ..., message_id: _Optional[str] = ..., permanent: _Optional[bool] = ..., reason: _Optional[str] = ...) -> None: ...

class AckReply(_message.Message):
    __slots__ = ("accepted",)
    ACCEPTED_FIELD_NUMBER: _ClassVar[int]
    accepted: bool
    def __init__(self, accepted: _Optional[bool] = ...) -> None: ...

class StatsRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class StatsReply(_message.Message):
    __slots__ = ("stats_json",)
    STATS_JSON_FIELD_NUMBER: _ClassVar[int]
    stats_json: str
    def __init__(self, stats_json: _Optional[str] = ...) -> None: ...
