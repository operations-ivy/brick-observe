"""The notification bus' events, subscriptions, and the Kafka producer and
consumer against a stand-in confluent_kafka."""

import json
import subprocess
import sys
import types

import pytest

from brick_observe import notify
from brick_observe.notify import Event, InvalidEvent, Subscription


def event(**overrides):
    fields = dict(source="brick-status", kind="host.down", severity="critical",
                  subject="brick666", text="brick666 is down")
    return Event(**(fields | overrides))


class TestEvent:
    def test_defaults(self):
        e = event()
        assert e.state == "firing"
        assert e.key == "brick-status:host.down:brick666"
        assert e.v == 1
        assert e.time.endswith("Z")
        assert e.id != event().id

    def test_round_trip(self):
        e = event(link="https://example.invalid/x")
        assert Event.from_json(e.to_json()) == e

    def test_resolved_keeps_the_key(self):
        e = event()
        r = e.resolved("brick666 is back")
        assert (r.state, r.key, r.text) == ("resolved", e.key, "brick666 is back")
        assert r.id != e.id

    @pytest.mark.parametrize("overrides", [
        {"kind": "Host.Down"}, {"kind": "host..down"}, {"kind": ""},
        {"severity": "page"}, {"state": "open"}, {"subject": ""}, {"text": 3}, {"v": 0},
    ])
    def test_invalid(self, overrides):
        with pytest.raises(InvalidEvent):
            event(**overrides)

    def test_unknown_fields_are_ignored(self):
        data = json.loads(event().to_json()) | {"v": 2, "colour": "red"}
        assert Event.from_dict(data).v == 2

    @pytest.mark.parametrize("raw", [b"not json", b"[1]", b'{"kind": "x"}'])
    def test_bad_messages(self, raw):
        with pytest.raises(InvalidEvent):
            Event.from_json(raw)


class TestSubscriptions:
    def test_glob_on_kind(self):
        sub = Subscription(kinds=("cluster.*",))
        assert sub.matches(event(kind="cluster.node.down"))
        assert not sub.matches(event(kind="home.camera.battery-low"))

    def test_min_severity(self):
        sub = Subscription(min_severity="warning")
        assert sub.matches(event(severity="critical"))
        assert sub.matches(event(severity="warning"))
        assert not sub.matches(event(severity="info"))

    def test_sources_and_states(self):
        sub = Subscription(sources=("alertmanager",), states=("firing",))
        assert sub.matches(event(source="alertmanager"))
        assert not sub.matches(event(source="brick-status"))
        assert not sub.matches(event(source="alertmanager", state="resolved"))

    def test_from_config_first_match_wins(self):
        subs = notify.subscriptions([
            {"kinds": ["cluster.*"], "min_severity": "critical", "action": "alarm"},
            {"kinds": "home.camera.*", "min_severity": "warning", "action": "chime"},
            {"action": "log"},
        ])
        assert notify.match(subs, event(kind="cluster.node.down")).action == "alarm"
        assert notify.match(subs, event(kind="cluster.node.down", severity="warning")).action == "log"
        assert notify.match(subs, event(kind="home.camera.battery-low", severity="warning")).action == "chime"
        assert notify.match(subs[:2], event(kind="home.camera.battery-low", severity="info")) is None

    @pytest.mark.parametrize("rules", [
        [{"kind": ["cluster.*"]}], [{"min_severity": "page"}], [{"states": ["open"]}], [{"kinds": []}], ["x"],
    ])
    def test_bad_config(self, rules):
        with pytest.raises(ValueError):
            notify.subscriptions(rules)


def test_kafka_config():
    assert notify.kafka_config("kafka:9092") == {"bootstrap.servers": "kafka:9092"}
    lan = notify.kafka_config("brick2000.local:31090", user="u", password="p", ca_file="/ca.crt")
    assert lan["security.protocol"] == "SASL_SSL"
    assert lan["sasl.mechanisms"] == "SCRAM-SHA-512"
    assert lan["ssl.ca.location"] == "/ca.crt"


class _Stop(Exception):
    """Ends the test's loop: consume() never stops on its own."""


class FakeMessage:
    def __init__(self, value, error=None, offset=0):
        self._value, self._error, self._offset = value, error, offset

    def value(self):
        return self._value

    def error(self):
        return self._error

    def offset(self):
        return self._offset


@pytest.fixture
def kafka(monkeypatch):
    """A stand-in confluent_kafka: a producer that records, a consumer that
    plays back `kafka.messages` and then stops the test's loop."""
    state = types.SimpleNamespace(produced=[], messages=[], configs=[], subscribed=None, closed=False)

    class Producer:
        def __init__(self, config):
            state.configs.append(config)

        def produce(self, topic, key, value, on_delivery):
            state.produced.append((topic, key, value))
            on_delivery(None, None)

        def poll(self, timeout):
            return 0

        def flush(self, timeout):
            return 0

    class Consumer:
        def __init__(self, config):
            state.configs.append(config)

        def subscribe(self, topics):
            state.subscribed = topics

        def poll(self, timeout):
            if not state.messages:
                raise _Stop
            return state.messages.pop(0)

        def close(self):
            state.closed = True

    module = types.ModuleType("confluent_kafka")
    module.Producer, module.Consumer = Producer, Consumer
    monkeypatch.setitem(sys.modules, "confluent_kafka", module)
    return state


def test_producer_sends_keyed_json(kafka):
    e = event()
    with notify.Producer({"bootstrap.servers": "k:9092"}) as producer:
        producer.send(e)
    topic, key, value = kafka.produced[0]
    assert (topic, key) == ("notifications", e.key.encode())
    assert Event.from_json(value) == e


def test_producer_counts_failed_deliveries(kafka):
    producer = notify.Producer({"bootstrap.servers": "k:9092"})
    producer._delivered("broker refused", None)
    producer._delivered(None, None)
    assert producer.failed == 1
    assert producer.flush(1) == 0


def test_consume_yields_matches_and_skips_the_rest(kafka):
    wanted = event(kind="cluster.node.down")
    kafka.messages = [
        None,
        FakeMessage(b"garbage", offset=1),
        FakeMessage(None, error="broker down"),
        FakeMessage(event(kind="home.camera.battery-low").to_json()),
        FakeMessage(wanted.to_json()),
    ]
    subs = notify.subscriptions([{"kinds": ["cluster.*"], "action": "alarm"}])
    got = []
    with pytest.raises(_Stop):
        for e, sub in notify.consume({"bootstrap.servers": "k:9092"}, subs, group="brick-panel"):
            got.append((e, sub.action))
    assert got == [(wanted, "alarm")]
    assert kafka.subscribed == ["notifications"]
    assert kafka.configs[0]["group.id"] == "brick-panel"
    assert kafka.configs[0]["auto.offset.reset"] == "latest"
    assert kafka.closed


def test_consume_needs_a_group(kafka):
    with pytest.raises(ValueError):
        notify.consume({"bootstrap.servers": "k:9092"}, [])


def test_consumer_settings():
    settings = notify.consumer_settings({"group.id": "board"}, from_beginning=True)
    assert settings == {"group.id": "board", "auto.offset.reset": "earliest"}


def test_events_need_only_the_standard_library():
    script = (
        "import sys\n"
        "for m in ('confluent_kafka', 'opentelemetry', 'prometheus_client'): sys.modules[m] = None\n"
        "from brick_observe import notify\n"
        "e = notify.Event(source='s', kind='a.b', severity='info', subject='x', text='t')\n"
        "assert notify.match(notify.subscriptions([{'kinds': ['a.*']}]), e)\n"
    )
    r = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
