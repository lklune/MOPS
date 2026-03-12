import json
import os
import re
from threading import Lock

from flask import Flask, Response, jsonify, request
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest


app = Flask(__name__)
lock = Lock()

# key: prometheus metric name
counter_map: dict[str, Counter] = {}


METRIC_RE = re.compile(r"[^a-zA-Z0-9_:]")


def sanitize_metric_name(metric_name: str) -> str:
    normalized = METRIC_RE.sub("_", metric_name)
    if not normalized:
        normalized = "metric"
    if normalized[0].isdigit():
        normalized = f"m_{normalized}"
    return normalized


def get_counter(metric_name: str) -> Counter:
    name = sanitize_metric_name(metric_name)
    with lock:
        if name not in counter_map:
            counter_map[name] = Counter(
                name,
                f"Dynamic metric '{metric_name}' from IoT services",
                labelnames=("service", "tags"),
            )
        return counter_map[name]


@app.get("/health")
def health() -> Response:
    return jsonify({"status": "UP"})


@app.post("/api/metrics/increment")
def increment_metric() -> Response:
    payload = request.get_json(silent=True) or {}
    service = str(payload.get("service", "unknown"))
    metric = str(payload.get("metric", "events_total"))
    value = float(payload.get("value", 1.0))
    tags = payload.get("tags", {})
    tags_json = json.dumps(tags, sort_keys=True, ensure_ascii=True)

    counter = get_counter(metric)
    counter.labels(service=service, tags=tags_json).inc(value)

    return jsonify({"status": "ok", "service": service, "metric": metric, "value": value})


@app.post("/api/metrics/remove")
def remove_metric() -> Response:
    payload = request.get_json(silent=True) or {}
    service = str(payload.get("service", "unknown"))
    metric = str(payload.get("metric", "events_total"))
    tags = payload.get("tags", {})
    tags_json = json.dumps(tags, sort_keys=True, ensure_ascii=True)

    counter = get_counter(metric)
    try:
        counter.remove(service, tags_json)
    except KeyError:
        pass

    return jsonify({"status": "ok", "service": service, "metric": metric})


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), mimetype=CONTENT_TYPE_LATEST)


if __name__ == "__main__":
    port = int(os.getenv("SERVER_PORT", "8083"))
    app.run(host="0.0.0.0", port=port)
