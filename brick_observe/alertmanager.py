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

Some resolves never come (brick-observe#5): Alertmanager sends none for an
alert silenced or inhibited after it fired, and a new pod can't resolve what
an earlier one sent. So the bridge reconciles (Reconciler): on start it reads
back from the topic what it said is firing (the newest event per key, source
`alertmanager`), and every RECONCILE_SECONDS it asks Alertmanager which alerts
are active (not silenced, not inhibited) and resolves the rest. Two guards
against wiping real alerts: a round counts only when Alertmanager has
Watchdog (a freshly restarted one has no alerts yet, and its notification log
keeps it from sending them again for hours), and an alert is resolved only
once it's been missing MISSES rounds in a row. A silenced alert leaves the bus;
when the silence ends, Alertmanager notifies it again and it comes back.

The answer is 200 once Kafka has the events, and 503 if it doesn't within
FLUSH_SECONDS, so Alertmanager retries. Alertmanager's own plumbing (Watchdog,
InfoInhibitor) is dropped here too, should a route send it.

Settings, from the environment: KAFKA_BOOTSTRAP (the cluster's plain
listener), PORT (8080), LINK (put on every event; empty for none),
ALERTMANAGER_URL (whose /api/v2/alerts it reconciles against; empty turns
reconciling off).
"""

from __future__ import annotations

import json
import os
import re
import threading
import time
import urllib.request
from collections.abc import Callable, Mapping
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
RECONCILE_SECONDS = 60.0
MISSES = 2  # rounds in a row an alert must be missing from Alertmanager before it's resolved
ALWAYS_FIRING = "Watchdog"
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
    """Sends a webhook payload's alerts that changed since it last saw them,
    and resolves the ones the Reconciler finds gone."""

    def __init__(self, producer: notify.Producer, link: str = "", flush_seconds: float = FLUSH_SECONDS) -> None:
        self.producer, self.link, self.flush_seconds = producer, link, flush_seconds
        self._firing: dict[str, notify.Event] = {}  # key: the firing event last sent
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
                elif event.state == "firing" and (sent := self._firing.get(event.key)) \
                        and sent.severity == event.severity:
                    counts["unchanged"] += 1
                else:
                    pending.append(event)
            self._send(pending)
            counts["sent"] = len(pending)
        return counts

    def restore(self, firing: Mapping[str, notify.Event]) -> None:
        """What an earlier pod said is firing (read back from the topic), so it
        can be resolved. What this pod has sent since is newer and stays."""
        with self._lock:
            for key, event in firing.items():
                self._firing.setdefault(key, event)

    def firing_keys(self) -> set[str]:
        with self._lock:
            return set(self._firing)

    def resolve(self, keys: set[str]) -> int:
        """Resolve these keys' alerts on the bus; how many went. Raises Undelivered."""
        with self._lock:
            pending = [self._firing[key].resolved() for key in sorted(keys & self._firing.keys())]
            self._send(pending, why="gone from Alertmanager")
            return len(pending)

    def _send(self, pending: list[notify.Event], why: str = "") -> None:
        """Under the lock. Remembered only once Kafka has them, so a retry resends."""
        failed_before = self.producer.failed
        for event in pending:
            self.producer.send(event)
        left = self.producer.flush(self.flush_seconds) if pending else 0
        if left or self.producer.failed > failed_before:
            raise Undelivered(f"{left} still queued, {self.producer.failed - failed_before} refused")
        for event in pending:
            if event.state == "resolved":
                self._firing.pop(event.key, None)
            else:
                self._firing[event.key] = event
            log.info("alert on the bus", kind=event.kind, subject=event.subject, state=event.state,
                     severity=event.severity, **({"why": why} if why else {}))


# ---------------------------------------------------------------- reconciling
def active_keys(url: str, timeout: float = 10.0) -> set[str] | None:
    """The bus keys of the alerts Alertmanager has active (not silenced, not
    inhibited; unprocessed counts as active), or None while it has no
    Watchdog: freshly restarted, it hasn't heard from Prometheus yet. Raises
    OSError or ValueError when it can't be asked."""
    with urllib.request.urlopen(f"{url.rstrip('/')}/api/v2/alerts?active=true", timeout=timeout) as resp:
        alerts = json.load(resp)
    if not isinstance(alerts, list):
        raise ValueError("Alertmanager's alerts aren't a list")
    if not any((a.get("labels") or {}).get("alertname") == ALWAYS_FIRING for a in alerts):
        return None
    return {f"{SOURCE}:{fingerprint}" for a in alerts
            if (a.get("status") or {}).get("state") != "suppressed" and (fingerprint := a.get("fingerprint"))}


def firing_on_bus(config: Mapping[str, str], topic: str = notify.TOPIC,
                  timeout: float = 30.0) -> dict[str, notify.Event]:
    """This bridge's events still firing on the topic: the newest event per
    key, source alertmanager, read from the topic's start to its end now."""
    from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

    consumer = Consumer(dict(config) | {"group.id": "notify-bridge-restore", "enable.auto.commit": "false"})
    try:
        meta = consumer.list_topics(topic, timeout=timeout).topics[topic]
        if meta.error is not None:
            raise RuntimeError(f"topic {topic}: {meta.error}")
        ends: dict[int, int] = {}  # partition: the offset after its last message now
        for partition in meta.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=timeout)
            if high > low:
                ends[partition] = high
        consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in ends])
        newest: dict[str, notify.Event] = {}
        deadline = time.monotonic() + timeout
        while ends:
            if time.monotonic() > deadline:
                raise TimeoutError(f"topic {topic} not read to its end in {timeout:.0f} s")
            if (message := consumer.poll(1.0)) is None:
                continue
            if error := message.error():
                raise RuntimeError(str(error))
            if message.offset() >= ends.get(message.partition(), 0) - 1:
                ends.pop(message.partition(), None)
            try:
                event = notify.Event.from_json(message.value())
            except notify.InvalidEvent:
                continue
            if event.source == SOURCE:
                newest[event.key] = event
        return {key: event for key, event in newest.items() if event.state == "firing"}
    finally:
        consumer.close()


class Reconciler:
    """Resolves on the bus what Alertmanager no longer has active. run() loops
    for ever: start it as a daemon thread."""

    def __init__(self, bridge: Bridge, active: Callable[[], set[str] | None],
                 on_bus: Callable[[], Mapping[str, notify.Event]], every: float = RECONCILE_SECONDS) -> None:
        self.bridge, self.active, self.on_bus, self.every = bridge, active, on_bus, every
        self.restored = False
        self._missing: dict[str, int] = {}  # key: rounds in a row Alertmanager hasn't had it

    def step(self) -> int:
        """One round; how many alerts it resolved. Raises what its calls raise."""
        if not self.restored:
            firing = self.on_bus()
            self.bridge.restore(firing)
            self.restored = True
            log.info("restored from the bus", firing=len(firing))
        active = self.active()
        if active is None:
            log.info("Alertmanager has no Watchdog yet; not reconciling this round")
            return 0
        gone = self.bridge.firing_keys() - active
        # Rebuilt from `gone` alone: a key Alertmanager has again starts over at zero.
        self._missing = {key: self._missing.get(key, 0) + 1 for key in gone}
        due = {key for key, rounds in self._missing.items() if rounds >= MISSES}
        resolved = self.bridge.resolve(due) if due else 0
        for key in due:
            self._missing.pop(key, None)
        return resolved

    def run(self) -> None:
        while True:
            try:
                self.step()
            except Exception as e:  # a daemon loop: Kafka or Alertmanager away, try next round
                log.warning("reconcile failed; trying again next round", error=str(e))
            time.sleep(self.every)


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
    if url := os.environ.get("ALERTMANAGER_URL", "http://kube-prometheus-stack-alertmanager.monitoring.svc:9093"):
        consumer_config = notify.kafka_config(bootstrap)
        reconciler = Reconciler(bridge, lambda: active_keys(url), lambda: firing_on_bus(consumer_config))
        threading.Thread(target=reconciler.run, daemon=True, name="reconcile").start()
    server = ThreadingHTTPServer(("0.0.0.0", port), handler(bridge, _counter()))
    log.info("listening", port=port, kafka=bootstrap, topic=producer.topic)
    try:
        server.serve_forever()
    finally:
        producer.close()


if __name__ == "__main__":
    main()
