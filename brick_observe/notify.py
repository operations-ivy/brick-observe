"""The notification bus (brick-k8s-config#46): every alert and notification
in the homelab as one small JSON event on Kafka's `notifications` topic.
Producers write events; any device, service or app reads them with its own
consumer group and picks the ones it cares about.

    from brick_observe import notify

    event = notify.Event(source="brick-status", kind="host.down",
                         severity="critical", subject="brick666",
                         text="brick666 has not answered for 5 minutes")
    with notify.Producer(config) as producer:
        producer.send(event)

    subs = notify.subscriptions(yaml.safe_load(f)["subscriptions"])
    for event, sub in notify.consume(config, subs):
        play(sub.action)

A consumer's subscriptions are its own config, a list of rules; the first
that matches an event wins:

    subscriptions:
      - kinds: ["cluster.*"]
        min_severity: critical
        action: alarm
      - kinds: ["home.camera.*"]
        min_severity: warning
        action: chime

The event, its validation and the matching need only the standard library.
Producer and consume() need confluent-kafka (the `kafka` extra, or Debian's
python3-confluent-kafka), imported only when they're used.
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import asdict, dataclass, field, fields
from datetime import UTC, datetime
from fnmatch import fnmatchcase
from typing import Any

import structlog

log = structlog.get_logger(__name__)

TOPIC = "notifications"
VERSION = 1
SEVERITIES = ("info", "warning", "critical")
_RANK = {severity: rank for rank, severity in enumerate(SEVERITIES)}
STATES = ("firing", "resolved")

# Dotted, lowercase, most general first: cluster.node.down, home.camera.battery-low.
_KIND = re.compile(r"[a-z0-9][a-z0-9_-]*(\.[a-z0-9][a-z0-9_-]*)*")
_REQUIRED = ("source", "kind", "severity", "subject", "text")
_OPTIONAL = ("state", "link", "key", "id", "time")


class InvalidEvent(ValueError):
    """A message that isn't a valid event."""


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True, kw_only=True)
class Event:
    """One notification. `key` groups one subject's events (a firing and its
    resolved share it); it defaults to source:kind:subject and is the Kafka
    message key. No addresses, tokens or personal data in any field."""

    source: str
    kind: str
    severity: str
    subject: str
    text: str
    state: str = "firing"
    link: str = ""
    key: str = ""
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    time: str = field(default_factory=_now)
    v: int = VERSION

    def __post_init__(self) -> None:
        for name in _REQUIRED:
            value = getattr(self, name)
            if not isinstance(value, str) or not value:
                raise InvalidEvent(f"{name} must be a non-empty string")
        if not _KIND.fullmatch(self.kind):
            raise InvalidEvent(f"kind {self.kind!r} is not dotted lowercase (cluster.node.down)")
        if self.severity not in SEVERITIES:
            raise InvalidEvent(f"severity {self.severity!r} is not one of {', '.join(SEVERITIES)}")
        if self.state not in STATES:
            raise InvalidEvent(f"state {self.state!r} is not one of {', '.join(STATES)}")
        if not isinstance(self.v, int) or self.v < 1:
            raise InvalidEvent(f"v {self.v!r} is not a schema version")
        if not self.key:
            object.__setattr__(self, "key", f"{self.source}:{self.kind}:{self.subject}")

    def resolved(self, text: str | None = None) -> Event:
        """The same subject's all-clear: same key, a new id and time."""
        return Event(source=self.source, kind=self.kind, severity=self.severity,
                     subject=self.subject, text=text or self.text, state="resolved",
                     link=self.link, key=self.key)

    def to_json(self) -> bytes:
        return json.dumps(asdict(self), separators=(",", ":")).encode()

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Event:
        """An event from its JSON object. Fields this version doesn't know are
        ignored, so a newer producer doesn't break an older consumer."""
        if not isinstance(data, Mapping):
            raise InvalidEvent("an event is a JSON object")
        missing = [name for name in _REQUIRED if name not in data]
        if missing:
            raise InvalidEvent(f"missing {', '.join(missing)}")
        known = {name: data[name] for name in (*_REQUIRED, *_OPTIONAL, "v") if name in data}
        return cls(**known)

    @classmethod
    def from_json(cls, raw: bytes | str) -> Event:
        try:
            data = json.loads(raw)
        except (ValueError, TypeError) as e:
            raise InvalidEvent(f"not JSON: {e}") from e
        return cls.from_dict(data)


_LISTS = {"kinds", "sources", "states"}


@dataclass(frozen=True)
class Subscription:
    """One rule of a consumer's: which events it wants and what to do. `kinds`
    are globs on kind (`cluster.*` matches cluster.node.down); empty
    `sources` or `states` mean any. `action` is the consumer's own word."""

    kinds: tuple[str, ...] = ("*",)
    min_severity: str = "info"
    sources: tuple[str, ...] = ()
    states: tuple[str, ...] = ()
    action: str = ""

    def __post_init__(self) -> None:
        if self.min_severity not in SEVERITIES:
            raise ValueError(f"min_severity {self.min_severity!r} is not one of {', '.join(SEVERITIES)}")
        if bad := [s for s in self.states if s not in STATES]:
            raise ValueError(f"states {bad} are not among {', '.join(STATES)}")
        if not self.kinds:
            raise ValueError("kinds is empty: it would match nothing")

    @classmethod
    def from_dict(cls, rule: Mapping[str, Any], index: int = 0) -> Subscription:
        """One rule from a consumer's config. A misspelt key is an error, not a
        rule that silently matches more than meant; a lone string does for a
        one-item list."""
        if not isinstance(rule, Mapping):
            raise ValueError(f"subscription {index} is not a mapping")
        known = {f.name for f in fields(cls)}
        if unknown := set(rule) - known:
            raise ValueError(f"subscription {index}: unknown keys {sorted(unknown)}")
        values = dict(rule)
        for name in _LISTS & values.keys():
            value = values[name]
            values[name] = (value,) if isinstance(value, str) else tuple(value)
        return cls(**values)

    def matches(self, event: Event) -> bool:
        return (
            _RANK[event.severity] >= _RANK[self.min_severity]
            and any(fnmatchcase(event.kind, pattern) for pattern in self.kinds)
            and (not self.sources or event.source in self.sources)
            and (not self.states or event.state in self.states)
        )


def subscriptions(rules: Iterable[Mapping[str, Any]]) -> list[Subscription]:
    """A consumer's rules from its config (a list of mappings)."""
    return [Subscription.from_dict(rule, i) for i, rule in enumerate(rules)]


def match(subs: Iterable[Subscription], event: Event) -> Subscription | None:
    """The first subscription that wants the event, or None."""
    return next((sub for sub in subs if sub.matches(event)), None)


def kafka_config(bootstrap: str, *, user: str = "", password: str = "", ca_file: str = "") -> dict[str, str]:
    """librdkafka's settings. With a user: the LAN listener (TLS from the
    cluster CA, SCRAM-SHA-512), for hosts off the cluster. Without: the
    cluster's own plain listener (kafka-kafka-bootstrap.brick-kafka.svc:9092)."""
    config = {"bootstrap.servers": bootstrap}
    if user:
        config |= {
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "SCRAM-SHA-512",
            "sasl.username": user,
            "sasl.password": password,
        }
        if ca_file:
            config["ssl.ca.location"] = ca_file
    return config


class Producer:
    """Sends events to the topic, keyed by their key. Use as a context
    manager, or call close(): it waits for what's queued to be delivered."""

    def __init__(self, config: Mapping[str, str], topic: str = TOPIC, timeout: float = 10.0) -> None:
        from confluent_kafka import Producer as KafkaProducer

        self.topic, self.timeout = topic, timeout
        self.failed = 0  # deliveries Kafka refused or that timed out, since the start
        self._producer = KafkaProducer(dict(config))

    def send(self, event: Event) -> None:
        self._producer.produce(self.topic, key=event.key.encode(), value=event.to_json(),
                               on_delivery=self._delivered)
        self._producer.poll(0)

    def _delivered(self, error: Any, message: Any) -> None:
        if error is not None:
            self.failed += 1
            log.warning("notification not delivered", error=str(error))

    def flush(self, timeout: float | None = None) -> int:
        """Wait for what's queued to be delivered (or fail); returns how many
        are still undelivered after `timeout` (default: the producer's)."""
        return self._producer.flush(self.timeout if timeout is None else timeout)

    def close(self) -> int:
        """Deliver what's queued; returns (and logs) how many are still undelivered."""
        if left := self.flush():
            log.warning("notifications left undelivered", count=left)
        return left

    def __enter__(self) -> Producer:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def consume(config: Mapping[str, str], subs: Iterable[Subscription], *, group: str | None = None,
            topic: str = TOPIC, from_beginning: bool = False,
            poll: float = 1.0) -> Iterator[tuple[Event, Subscription]]:
    """The events this consumer wants, each with the subscription that
    matched, forever. `group` (default: the config's group.id) keeps this
    consumer's place across restarts; a new group starts at the newest event
    unless `from_beginning`. Messages that aren't valid events are logged and
    skipped. A missing group is an error here, at the call."""
    settings = consumer_settings(config, group=group, from_beginning=from_beginning)
    return _consume(settings, list(subs), topic, poll)


def consumer_settings(config: Mapping[str, str], *, group: str | None = None,
                      from_beginning: bool = False) -> dict[str, str]:
    """librdkafka's consumer settings: the config, the group, where a new group starts."""
    settings = dict(config)
    if group:
        settings["group.id"] = group
    if "group.id" not in settings:
        raise ValueError("a consumer needs a group: pass group= or group.id")
    settings.setdefault("auto.offset.reset", "earliest" if from_beginning else "latest")
    return settings


def _consume(settings: dict[str, str], subs: list[Subscription], topic: str,
             poll: float) -> Iterator[tuple[Event, Subscription]]:
    from confluent_kafka import Consumer as KafkaConsumer

    consumer = KafkaConsumer(settings)
    consumer.subscribe([topic])
    try:
        while True:
            message = consumer.poll(poll)
            if message is None:
                continue
            if message.error():
                log.warning("kafka error", topic=topic, error=str(message.error()))
                continue
            try:
                event = Event.from_json(message.value())
            except InvalidEvent as e:
                log.warning("not a notification event", topic=topic, offset=message.offset(), error=str(e))
                continue
            if sub := match(subs, event):
                yield event, sub
    finally:
        consumer.close()
