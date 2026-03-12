import json
import logging
import os
import socket
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List

import pika
import redis
import requests
from pydantic import BaseModel, Field, ValidationError
from pymongo import MongoClient
from prometheus_client import Counter, Histogram, start_http_server


class LogstashJsonHandler(logging.Handler):
    def __init__(self, host: str, port: int, service: str):
        super().__init__()
        self.host = host
        self.port = port
        self.service = service

    def emit(self, record: logging.LogRecord) -> None:
        payload = {
            "@timestamp": int(time.time() * 1000),
            "service": self.service,
            "level": record.levelname,
            "message": record.getMessage(),
        }
        try:
            with socket.create_connection((self.host, self.port), timeout=0.2) as sock:
                sock.sendall((json.dumps(payload) + "\n").encode("utf-8"))
        except Exception:
            pass


logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
if os.getenv("LOGSTASH_HOST"):
    logging.getLogger().addHandler(
        LogstashJsonHandler(
            host=os.getenv("LOGSTASH_HOST", "logstash"),
            port=int(os.getenv("LOGSTASH_PORT", "5000")),
            service="rule-engine",
        )
    )


class RoomMessage(BaseModel):
    deviceId: int = Field(ge=1)
    humidity: float
    roomTemp: float
    timestamp: int


@dataclass
class Config:
    rabbitmq_host: str = os.getenv("RABBITMQ_HOST", "localhost")
    rabbitmq_queue: str = os.getenv("RABBITMQ_QUEUE", "room.readings")

    redis_host: str = os.getenv("REDIS_HOST", "localhost")
    redis_port: int = int(os.getenv("REDIS_PORT", "6379"))

    mongodb_uri: str = os.getenv("MONGODB_URI", "mongodb://localhost:27017/iot")
    metrics_service_url: str = os.getenv("METRICS_SERVICE_URL", "http://localhost:8083")
    local_metrics_port: int = int(os.getenv("LOCAL_METRICS_PORT", "9104"))


cfg = Config()

processed_total = Counter("rule_engine_processed_total", "Total messages processed")
triggers_total = Counter("rule_engine_triggers_total", "Total rule triggers", ["rule_type"])
processing_seconds = Histogram("rule_engine_processing_seconds", "Rule engine processing latency")


class RuleEngineRuntime:
    def __init__(self, config: Config):
        self.config = config
        self.redis = redis.Redis(host=config.redis_host, port=config.redis_port, decode_responses=True)
        self.mongo_client = MongoClient(config.mongodb_uri)
        self.events_collection = self.mongo_client.get_default_database()["rule_events"]

    def _report_metric(self, metric: str, value: float = 1.0, tags: Dict[str, str] | None = None) -> None:
        payload = {
            "service": "rule-engine",
            "metric": metric,
            "value": value,
            "tags": tags or {},
        }
        try:
            requests.post(
                f"{self.config.metrics_service_url}/api/metrics/increment",
                json=payload,
                timeout=0.5,
            )
        except Exception as exc:
            logging.debug("Metric send failed: %s", exc)

    def _insert_to_redis(self, payload: RoomMessage) -> List[Dict[str, Any]]:
        key = f"device:{payload.deviceId}:last_messages"
        encoded = payload.model_dump_json()
        self.redis.zadd(key, {encoded: payload.timestamp})

        size = self.redis.zcard(key)
        if size > 10:
            self.redis.zremrangebyrank(key, 0, size - 11)

        values = self.redis.zrange(key, 0, -1)
        ordered = [json.loads(item) for item in values]
        ordered.sort(key=lambda row: row["timestamp"])
        return ordered

    def _trigger_event(self, payload: RoomMessage, rule_type: str, details: Dict[str, Any]) -> None:
        event = {
            "deviceId": payload.deviceId,
            "ruleType": rule_type,
            "triggeredAt": datetime.now(timezone.utc).isoformat(),
            "payload": payload.model_dump(),
            "details": details,
        }
        self.events_collection.insert_one(event)
        logging.info(
            "rule_triggered %s",
            json.dumps(
                {
                    "ruleType": rule_type,
                    "deviceId": payload.deviceId,
                    "humidity": payload.humidity,
                    "roomTemp": payload.roomTemp,
                    "timestamp": payload.timestamp,
                    "details": details,
                },
                ensure_ascii=True,
            ),
        )
        triggers_total.labels(rule_type=rule_type).inc()
        self._report_metric("rule_triggers_total", tags={"rule": rule_type})

    def evaluate(self, payload: RoomMessage) -> None:
        messages = self._insert_to_redis(payload)

        if payload.humidity > 70:
            self._trigger_event(payload, "instant_high_humidity", {"threshold": 70})

        if payload.humidity < 25:
            self._trigger_event(payload, "instant_low_humidity", {"threshold": 25})

        if payload.roomTemp > 30:
            self._trigger_event(payload, "instant_room_too_hot", {"threshold": 30})

        if len(messages) >= 3:
            tail = messages[-3:]
            if all(msg["roomTemp"] < 16 for msg in tail):
                self._trigger_event(payload, "sustained_room_cold", {"window": 3, "threshold": 16})

    def process_message(self, body: bytes) -> None:
        processed_total.inc()
        with processing_seconds.time():
            try:
                decoded = json.loads(body.decode("utf-8"))
                payload = RoomMessage.model_validate(decoded)
            except (json.JSONDecodeError, ValidationError):
                self._report_metric("messages_total", tags={"type": "invalid"})
                return

            self._report_metric("messages_total", tags={"type": "processed"})
            self.evaluate(payload)


runtime = RuleEngineRuntime(cfg)


def consume_forever() -> None:
    while True:
        connection = None
        try:
            params = pika.ConnectionParameters(host=cfg.rabbitmq_host)
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            channel.queue_declare(queue=cfg.rabbitmq_queue, durable=True)
            channel.basic_qos(prefetch_count=1)

            def callback(ch, _method, _properties, body):
                runtime.process_message(body)
                ch.basic_ack(delivery_tag=_method.delivery_tag)

            channel.basic_consume(queue=cfg.rabbitmq_queue, on_message_callback=callback)
            logging.info("Rule Engine started consuming queue: %s", cfg.rabbitmq_queue)
            channel.start_consuming()
        except Exception as exc:
            logging.warning("RabbitMQ consume loop failed: %s", exc)
            time.sleep(2)
        finally:
            if connection and connection.is_open:
                connection.close()


def main() -> None:
    start_http_server(cfg.local_metrics_port)
    consume_forever()


if __name__ == "__main__":
    main()
