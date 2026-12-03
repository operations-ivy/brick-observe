"""The Alertmanager bridge: webhook alerts to bus events, de-duplicated, and
its HTTP server against a stand-in producer."""

import json
import threading
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

import pytest

from brick_observe import alertmanager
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
