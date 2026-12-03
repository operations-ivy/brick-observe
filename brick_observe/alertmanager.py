"""Alertmanager's alerts on the notification bus (brick-k8s-config#46): a
webhook receiver that turns each alert into a notify.Event on Kafka's
`notifications` topic, firing and resolved.

    python -m brick_observe.alertmanager     # the notify-bridge image's command

Alertmanager posts its webhook payload to /alertmanager. Each alert becomes
one event:

- kind `cluster.alert.<alertname in kebab case>` (KubePodCrashLooping:
  cluster.alert.kube-pod-crash-looping), source `alertmanager`;
- severity from the `severity` label (critical, warning; anything else info);
- subject the first of the labels in WHERE, else the alert's name;
- text the `summary` annotation (else `description`, else the name), one line;
- key `alertmanager:<fingerprint>`, so its firing and resolved share it.

Alertmanager repeats firing alerts (repeat_interval) and resends a group when
any alert in it changes: an alert goes on the bus only when its state or
severity changes. That memory is the pod's own, so a restart may send each
firing alert once more; consumers treat a repeat by key as the same alert.

The answer is 200 once Kafka has the events, and 503 if it doesn't within
FLUSH_SECONDS, so Alertmanager retries. Alertmanager's own plumbing (Watchdog,
InfoInhibitor) is dropped here too, should a route send it.

Settings, from the environment: KAFKA_BOOTSTRAP (the cluster's plain
listener), PORT (8080), LINK (put on every event; empty for none).
"""

from __future__ import annotations

import json
import os
import re
import threading
from collections.abc import Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import structlog

from . import metrics, notify
from .httpserver import Observed

log = structlog.get_logger("brick_observe.alertmanager")

SOURCE = "alertmanager"
IGNORED = frozenset({"Watchdog", "InfoInhibitor"})
# Labels that say where an alert is, best first.
WHERE = ("node", "instance", "pod", "deployment", "statefulset", "daemonset", "job_name", "service",
         "job", "namespace")
SEVERITIES = {"critical": "critical", "warning": "warning"}
FLUSH_SECONDS = 10.0
TEXT_LIMIT = 200
# Where a word ends inside a CamelCase name: lower-to-upper ("yD" in
# "ProxyDown"), or the end of a run of capitals ("UT" in "CPUThrottling").
_WORD_BREAK = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")
_NOT_KIND = re.compile(r"[^a-z0-9_-]+")


def kebab(name: str) -> str:
    """An alert's name as a kind segment: KubePodCrashLooping, kube-pod-crash-looping."""
    words = _WORD_BREAK.sub("-", name).lower()
    return _NOT_KIND.sub("-", words).strip("-") or "unnamed"


def to_event(alert: Mapping[str, Any], link: str = "") -> notify.Event | None:
    """One webhook alert as a bus event, or None for Alertmanager's plumbing.
    ValueError if it isn't shaped like one."""
    if not isinstance(alert, Mapping):
        raise ValueError("an alert is a JSON object")
    labels = alert.get("labels") or {}
    if not isinstance(labels, Mapping):
        raise ValueError("an alert's labels are a JSON object")
    name = labels.get("alertname", "")
    if not name or name in IGNORED:
        return None
    annotations = alert.get("annotations") or {}
    if not isinstance(annotations, Mapping):
        raise ValueError("an alert's annotations are a JSON object")
    resolved = alert.get("status") == "resolved"
    text = (annotations.get("summary") or annotations.get("description") or name).strip()
    subject = next((labels[label] for label in WHERE if labels.get(label)), name)
    fingerprint = alert.get("fingerprint") or f"{name}:{subject}"
    when = alert.get("endsAt" if resolved else "startsAt") or ""
    extra = {"time": when} if when and not when.startswith("0001-") else {}
    return notify.Event(
        source=SOURCE,
        kind=f"cluster.alert.{kebab(name)}",
        severity=SEVERITIES.get(labels.get("severity", ""), "info"),
        subject=subject,
        text=text.splitlines()[0][:TEXT_LIMIT],
        state="resolved" if resolved else "firing",
        link=link,
        key=f"{SOURCE}:{fingerprint}",
        **extra,
    )


class Undelivered(Exception):
    """Kafka didn't take the events in time."""


class Bridge:
    """Sends a webhook payload's alerts that changed since it last saw them."""

    def __init__(self, producer: notify.Producer, link: str = "", flush_seconds: float = FLUSH_SECONDS) -> None:
        self.producer, self.link, self.flush_seconds = producer, link, flush_seconds
        self._seen: dict[str, tuple[str, str]] = {}  # key: (state, severity) last sent
        self._lock = threading.Lock()

    def handle(self, payload: Mapping[str, Any]) -> dict[str, int]:
        """Counts by result: sent, unchanged, ignored. Raises Undelivered."""
        if not isinstance(payload, Mapping):
            raise ValueError("the payload is a JSON object")
        alerts = payload.get("alerts")
        if not isinstance(alerts, list):
            raise ValueError("no alerts list in the payload")
        counts = {"sent": 0, "unchanged": 0, "ignored": 0}
        with self._lock:  # one payload at a time: the flush and failure count are the producer's
            pending = []
            for alert in alerts:
                event = to_event(alert, self.link)
                if event is None:
                    counts["ignored"] += 1
                elif self._seen.get(event.key) == (event.state, event.severity):
                    counts["unchanged"] += 1
                else:
                    pending.append(event)
            failed_before = self.producer.failed
            for event in pending:
                self.producer.send(event)
            left = self.producer.flush(self.flush_seconds) if pending else 0
            if left or self.producer.failed > failed_before:
                raise Undelivered(f"{left} still queued, {self.producer.failed - failed_before} refused")
            for event in pending:  # remembered only once Kafka has them, so a retry resends
                if event.state == "resolved":
                    self._seen.pop(event.key, None)
                else:
                    self._seen[event.key] = (event.state, event.severity)
                log.info("alert on the bus", kind=event.kind, subject=event.subject, state=event.state,
                         severity=event.severity)
            counts["sent"] = len(pending)
        return counts


def _counter():
    if not metrics.available():
        return None
    import prometheus_client

    return prometheus_client.Counter("notify_bridge_alerts", "Alerts from Alertmanager, by result.", ["result"])


def handler(bridge: Bridge, counter: Any = None) -> type[BaseHTTPRequestHandler]:
    class Handler(Observed, BaseHTTPRequestHandler):
        routes = {"/alertmanager"}

        def do_GET(self) -> None:
            if self.path == "/health":
                self._answer(200, b"ok\n", "text/plain")
            elif self.path == "/metrics" and metrics.available():
                body, content_type = metrics.exposition()
                self._answer(200, body, content_type)
            else:
                self._answer(404, b"not found\n", "text/plain")

        def do_POST(self) -> None:
            if self.path != "/alertmanager":
                self._answer(404, b"not found\n", "text/plain")
                return
            try:
                length = int(self.headers.get("Content-Length") or 0)
                payload = json.loads(self.rfile.read(length))
                counts = bridge.handle(payload)
            except ValueError as e:  # JSONDecodeError included
                log.warning("not an Alertmanager payload", error=str(e))
                self._answer(400, b"not an Alertmanager webhook payload\n", "text/plain")
                return
            except Undelivered as e:
                log.warning("alerts not delivered to Kafka; Alertmanager will retry", error=str(e))
                self._answer(503, b"kafka unavailable\n", "text/plain")
                return
            if counter is not None:
                for result, n in counts.items():
                    counter.labels(result).inc(n)
            self._answer(200, json.dumps(counts).encode() + b"\n", "application/json")

        def _answer(self, code: int, body: bytes, content_type: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    return Handler


def main() -> None:
    from . import init

    init("notify-bridge")
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka-kafka-bootstrap.brick-kafka.svc:9092")
    port = int(os.environ.get("PORT", "8080"))
    # An event Kafka hasn't taken within the flush window is dropped, not sent
    # late: Alertmanager's retry sends it again.
    config = notify.kafka_config(bootstrap) | {"message.timeout.ms": str(int(FLUSH_SECONDS * 1000))}
    producer = notify.Producer(config, timeout=FLUSH_SECONDS)
    bridge = Bridge(producer, link=os.environ.get("LINK", ""))
    server = ThreadingHTTPServer(("0.0.0.0", port), handler(bridge, _counter()))
    log.info("listening", port=port, kafka=bootstrap, topic=producer.topic)
    try:
        server.serve_forever()
    finally:
        producer.close()


if __name__ == "__main__":
    main()
