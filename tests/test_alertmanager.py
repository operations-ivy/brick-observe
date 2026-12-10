"""The Alertmanager bridge: webhook alerts to bus events, de-duplicated, and
its HTTP server against a stand-in producer."""

import io
import json
import threading
import types
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

import pytest

from brick_observe import alertmanager, notify
from brick_observe.alertmanager import Bridge, Undelivered, kebab, to_event


def alert(name="KubePodCrashLooping", status="firing", severity="warning", fingerprint="f1", **labels):
    return {
        "status": status,
        "labels": {"alertname": name, "severity": severity, **labels},
        "annotations": {"summary": "Pod is crash looping.\nSecond line.", "description": "long"},
        "startsAt": "2026-12-03T05:00:00.123Z",
        "endsAt": "2026-12-03T05:10:00Z" if status == "resolved" else "0001-01-01T00:00:00Z",
        "fingerprint": fingerprint,
    }


class FakeProducer:
    topic = "notifications"

    def __init__(self, left=0, refuse=False):
        self.sent, self.left, self.refuse, self.failed = [], left, refuse, 0

    def send(self, event):
        self.sent.append(event)
        if self.refuse:
            self.failed += 1

    def flush(self, timeout=None):
        return self.left


@pytest.mark.parametrize("name, kind", [
    ("KubePodCrashLooping", "kube-pod-crash-looping"),
    ("CPUThrottlingHigh", "cpu-throttling-high"),
    ("ArgoAppOutOfSync", "argo-app-out-of-sync"),
    ("node_disk full!", "node_disk-full"),
])
def test_kebab(name, kind):
    assert kebab(name) == kind


def test_firing_alert():
    e = to_event(alert(pod="overwatch-web-1", namespace="overwatch"), link="https://example.invalid")
    assert (e.source, e.kind, e.severity, e.state) == ("alertmanager", "cluster.alert.kube-pod-crash-looping",
                                                       "warning", "firing")
    assert e.subject == "overwatch-web-1"  # pod before namespace
    assert e.text == "Pod is crash looping."
    assert e.key == "alertmanager:f1"
    assert e.time == "2026-12-03T05:00:00.123Z"
    assert e.link == "https://example.invalid"


def test_resolved_alert_keeps_the_key_and_takes_the_end_time():
    e = to_event(alert(status="resolved", node="brick666"))
    assert (e.state, e.key, e.subject, e.time) == ("resolved", "alertmanager:f1", "brick666", "2026-12-03T05:10:00Z")


def test_severity_and_subject_fallbacks():
    e = to_event({"status": "firing", "labels": {"alertname": "Odd", "severity": "none"}})
    assert (e.severity, e.subject, e.text, e.key) == ("info", "Odd", "Odd", "alertmanager:Odd:Odd")


@pytest.mark.parametrize("labels", [{"alertname": "Watchdog"}, {"alertname": "InfoInhibitor"}, {}])
def test_plumbing_is_ignored(labels):
    assert to_event({"status": "firing", "labels": labels}) is None


def test_only_changes_go_out():
    producer = FakeProducer()
    bridge = Bridge(producer)
    first = bridge.handle({"alerts": [alert(), alert(name="Watchdog", fingerprint="w")]})
    assert first == {"sent": 1, "unchanged": 0, "ignored": 1}
    assert bridge.handle({"alerts": [alert()]})["unchanged"] == 1          # Alertmanager's repeat
    assert bridge.handle({"alerts": [alert(severity="critical")]})["sent"] == 1  # escalated
    assert bridge.handle({"alerts": [alert(status="resolved")]})["sent"] == 1
    assert bridge.handle({"alerts": [alert()]})["sent"] == 1               # fires again
    assert [e.state for e in producer.sent] == ["firing", "firing", "resolved", "firing"]


@pytest.mark.parametrize("producer", [FakeProducer(left=1), FakeProducer(refuse=True)])
def test_undelivered_is_not_remembered(producer):
    bridge = Bridge(producer)
    with pytest.raises(Undelivered):
        bridge.handle({"alerts": [alert()]})
    producer.left, producer.refuse = 0, False
    assert bridge.handle({"alerts": [alert()]})["sent"] == 1  # Alertmanager's retry goes out


@pytest.mark.parametrize("payload", [{"nope": 1}, [1], {"alerts": [1]}, {"alerts": [{"labels": [1]}]}])
def test_bad_payload(payload):
    with pytest.raises(ValueError):
        Bridge(FakeProducer()).handle(payload)


@pytest.fixture
def server():
    producer = FakeProducer()
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), alertmanager.handler(Bridge(producer)))
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}", producer
    httpd.shutdown()
    httpd.server_close()


def post(url, body):
    req = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def test_http(server):
    base, producer = server
    status, body = post(f"{base}/alertmanager", json.dumps({"version": "4", "alerts": [alert()]}).encode())
    assert status == 200 and json.loads(body)["sent"] == 1
    assert producer.sent[0].kind == "cluster.alert.kube-pod-crash-looping"
    assert post(f"{base}/alertmanager", b"not json")[0] == 400
    assert post(f"{base}/alertmanager", b"[1, 2]")[0] == 400
    assert post(f"{base}/elsewhere", b"{}")[0] == 404
    producer.left = 1
    assert post(f"{base}/alertmanager", json.dumps({"alerts": [alert(fingerprint="f2")]}).encode())[0] == 503
    with urllib.request.urlopen(f"{base}/health", timeout=5) as r:
        assert r.status == 200


# ---------------------------------------------------------------- reconciling
def firing_event(fingerprint, severity="warning"):
    return to_event(alert(fingerprint=fingerprint, severity=severity))


def reconciler(bridge, active, on_bus=dict):
    answers = iter(active)
    return alertmanager.Reconciler(bridge, lambda: next(answers), on_bus)


def test_a_silenced_alert_is_resolved_after_two_rounds():
    producer = FakeProducer()
    bridge = Bridge(producer)
    bridge.handle({"alerts": [alert(fingerprint="a"), alert(fingerprint="b")]})
    rec = reconciler(bridge, [{"alertmanager:a"}, {"alertmanager:a"}, {"alertmanager:a"}])
    assert rec.step() == 0                      # b missing once: could be a blip
    assert rec.step() == 1                      # twice in a row: gone
    assert producer.sent[-1].state == "resolved" and producer.sent[-1].key == "alertmanager:b"
    assert bridge.firing_keys() == {"alertmanager:a"}
    assert rec.step() == 0                      # resolved once, not again


def test_a_blip_resets_the_count():
    bridge = Bridge(FakeProducer())
    bridge.handle({"alerts": [alert(fingerprint="a")]})
    rec = reconciler(bridge, [set(), {"alertmanager:a"}, set()])
    assert [rec.step() for _ in range(3)] == [0, 0, 0]


def test_no_watchdog_means_no_round():
    bridge = Bridge(FakeProducer())
    bridge.handle({"alerts": [alert(fingerprint="a")]})
    rec = reconciler(bridge, [None, None, None])
    assert [rec.step() for _ in range(3)] == [0, 0, 0]
    assert bridge.firing_keys() == {"alertmanager:a"}


def test_restore_resolves_what_an_earlier_pod_sent():
    producer = FakeProducer()
    bridge = Bridge(producer)
    bridge.handle({"alerts": [alert(fingerprint="a", severity="critical")]})  # this pod's: newer
    earlier = {"alertmanager:a": firing_event("a"), "alertmanager:old": firing_event("old")}
    rec = reconciler(bridge, [{"alertmanager:a"}, {"alertmanager:a"}], on_bus=lambda: earlier)
    rec.step()
    assert rec.restored and bridge.firing_keys() == {"alertmanager:a", "alertmanager:old"}
    assert rec.step() == 1
    assert producer.sent[-1].key == "alertmanager:old" and producer.sent[-1].state == "resolved"
    # The repeat of this pod's critical alert is still unchanged: restore didn't overwrite it.
    assert bridge.handle({"alerts": [alert(fingerprint="a", severity="critical")]})["unchanged"] == 1


def test_a_failed_restore_is_tried_again():
    calls = []

    def on_bus():
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("kafka away")
        return {}
    rec = reconciler(Bridge(FakeProducer()), [set()], on_bus=on_bus)
    with pytest.raises(RuntimeError):
        rec.step()
    assert not rec.restored
    rec.step()
    assert rec.restored and len(calls) == 2


def test_an_undelivered_resolve_stays_firing():
    producer = FakeProducer()
    bridge = Bridge(producer)
    bridge.handle({"alerts": [alert(fingerprint="a")]})
    producer.left = 1
    with pytest.raises(Undelivered):
        bridge.resolve({"alertmanager:a"})
    assert bridge.firing_keys() == {"alertmanager:a"}
    producer.left = 0
    assert bridge.resolve({"alertmanager:a", "alertmanager:unknown"}) == 1


def am_alert(name, fingerprint, state="active"):
    return {"labels": {"alertname": name}, "fingerprint": fingerprint, "status": {"state": state}}


def serve_json(monkeypatch, body):
    seen = []

    class Resp(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    def urlopen(url, timeout):
        seen.append(url)
        return Resp(json.dumps(body).encode())
    monkeypatch.setattr(alertmanager.urllib.request, "urlopen", urlopen)
    return seen


def test_active_keys(monkeypatch):
    seen = serve_json(monkeypatch, [am_alert("Watchdog", "w"), am_alert("A", "a"),
                                    am_alert("B", "b", "suppressed"), am_alert("C", "c", "unprocessed")])
    assert alertmanager.active_keys("http://am:9093/") == {"alertmanager:w", "alertmanager:a", "alertmanager:c"}
    assert seen == ["http://am:9093/api/v2/alerts?active=true"]


def test_active_keys_without_watchdog_is_none(monkeypatch):
    serve_json(monkeypatch, [am_alert("A", "a")])
    assert alertmanager.active_keys("http://am:9093") is None
    serve_json(monkeypatch, {"not": "a list"})
    with pytest.raises(ValueError):
        alertmanager.active_keys("http://am:9093")


class FakeMessage:
    def __init__(self, partition, offset, value):
        self._p, self._o, self._v = partition, offset, value

    def error(self):
        return None

    def partition(self):
        return self._p

    def offset(self):
        return self._o

    def value(self):
        return self._v


def test_firing_on_bus(monkeypatch):
    confluent_kafka = pytest.importorskip("confluent_kafka")
    other = notify.Event(source="brick-status", kind="board.check", severity="warning", subject="x", text="t")
    values = [firing_event("a").to_json(), firing_event("b").to_json(), b"not json",
              other.to_json(), firing_event("a").resolved().to_json()]
    messages = [FakeMessage(0, i, v) for i, v in enumerate(values)]

    class FakeConsumer:
        def __init__(self, config):
            assert config["enable.auto.commit"] == "false"
            self.closed = False

        def list_topics(self, topic, timeout):
            return types.SimpleNamespace(topics={topic: types.SimpleNamespace(error=None, partitions={0: None})})

        def get_watermark_offsets(self, tp, timeout):
            return 0, len(messages)

        def assign(self, parts):
            assert [p.partition for p in parts] == [0]

        def poll(self, timeout):
            return messages.pop(0) if messages else None

        def close(self):
            pass

    monkeypatch.setattr(confluent_kafka, "Consumer", FakeConsumer)
    assert set(alertmanager.firing_on_bus({"bootstrap.servers": "k:9092"})) == {"alertmanager:b"}
