# Changelog

Semantic versioning: a metric or log field renamed or removed is a major
version (dashboards and alerts depend on them).

## 0.4.0

- `brick_observe.alertmanager` reconciles (#5): a resolve Alertmanager never
  sends (an alert silenced or inhibited after it fired) or that an earlier
  pod can't send (it restarted) no longer leaves the alert on the bus for the
  topic's 7 days. On start the bridge reads back from the topic what it said
  is firing; every minute it asks Alertmanager (`ALERTMANAGER_URL`) for its
  active alerts and resolves the rest, after two rounds missing in a row and
  only while Alertmanager has its Watchdog.

## 0.3.0

- `brick_observe.alertmanager`: the notification bus' Alertmanager bridge
  (brick-k8s-config#46). A webhook receiver (`/alertmanager`) that puts each
  alert on the `notifications` topic as `cluster.alert.<name>`, firing and
  resolved, only when its state or severity changes; 503 when Kafka doesn't
  take the events, so Alertmanager retries. Image `whitepatrick/notify-bridge`
  (`Dockerfile`), deployed from `k8s_config/` (namespace `notify`).
- `notify.Producer.flush()`, and `Producer.failed`: deliveries Kafka refused.

## 0.2.0

- `brick_observe.notify`: the notification bus (brick-k8s-config#46). `Event`,
  one small JSON event on Kafka's `notifications` topic (source, kind,
  severity, state, subject, text, link, key, id, time, `v`), validated, with
  unknown fields ignored; `subscriptions()` and `match()`, a consumer's rules
  (globs on kind, a minimum severity, sources, states, an action);
  `Producer` and `consume()` over confluent-kafka (the new `kafka` extra),
  and `kafka_config()` for the cluster's plain and LAN listeners. The event
  and the matching need only the standard library.

## 0.1.1

- `brick_observe.flask.instrument()` silences Flask's start-up banner, which
  bypassed logging: now every line a Flask service writes is JSON.

## 0.1.0

First release (brick-k8s-config#40).

- `init()`: structlog logs (JSON with `LOG_FORMAT=json`), the stdlib loggers
  through the same renderer, one-line exceptions, uncaught exceptions and
  warnings logged; OTLP tracing when `OTEL_EXPORTER_OTLP_ENDPOINT` is set;
  `service_info`.
- `brick_observe.flask.instrument()` and `brick_observe.httpserver.Observed`:
  the `http_server_*` metrics, a span per request, one access line per request.
- `instrument_requests()`: the `http_client_*` metrics by upstream, client
  spans, `traceparent` sent on.
- `job()`: a run's result, duration and last success pushed to the
  Pushgateway, one span per run.
- `span()`, working without OpenTelemetry too.
- `python -m brick_observe env|podmonitor|dashboard`: the container env, a
  PodMonitor, and the standard Grafana dashboard.
