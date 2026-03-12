import json
import logging
import os
import socket
import time
from dataclasses import dataclass
from typing import Any, Dict

import paho.mqtt.client as mqtt
import pika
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
            service="iot-controller",
        )
    )


class RoomMqttPayload(BaseModel):
    deviceId: int = Field(ge=1)
    humidity: float = Field(ge=0, le=100)
    roomTemp: float = Field(ge=5, le=40)
    timestamp: int


@dataclass
class Config:
    mqtt_broker: str = os.getenv("MQTT_BROKER", "tcp://localhost:1883")
    mqtt_topic: str = os.getenv("MQTT_TOPIC", "$share/iot-controllers/room/telemetry")
    mqtt_client_id: str = os.getenv("MQTT_CLIENT_ID", f"iot-controller-{socket.gethostname()}")

    rabbitmq_host: str = os.getenv("RABBITMQ_HOST", "localhost")
    rabbitmq_queue: str = os.getenv("RABBITMQ_QUEUE", "room.readings")

    mongodb_uri: str = os.getenv("MONGODB_URI", "mongodb://localhost:27017/iot")

    metrics_service_url: str = os.getenv("METRICS_SERVICE_URL", "http://localhost:8083")
    local_metrics_port: int = int(os.getenv("LOCAL_METRICS_PORT", "9102"))


cfg = Config()

received_total = Counter("iot_controller_received_total", "Total MQTT messages received")
valid_total = Counter("iot_controller_valid_total", "Total valid messages")
invalid_total = Counter("iot_controller_invalid_total", "Total invalid messages")
processing_seconds = Histogram("iot_controller_processing_seconds", "Message processing latency")
MAX_INVALID_PAYLOAD_LOG_CHARS = int(os.getenv("MAX_INVALID_PAYLOAD_LOG_CHARS", "600"))


class ControllerRuntime:
    def __init__(self, config: Config):
        self.config = config
        self.mongo_client = MongoClient(config.mongodb_uri)
        self.mongo_collection = self.mongo_client.get_default_database()["room_readings"]
        self.rabbit_connection = None
        self.rabbit_channel = None
        self._connect_rabbit()

    def _connect_rabbit(self) -> None:
        while True:
            try:
                params = pika.ConnectionParameters(host=self.config.rabbitmq_host)
                self.rabbit_connection = pika.BlockingConnection(params)
                self.rabbit_channel = self.rabbit_connection.channel()
                self.rabbit_channel.queue_declare(queue=self.config.rabbitmq_queue, durable=True)
                logging.info("Connected to RabbitMQ")
                return
            except Exception as exc:
                logging.warning("RabbitMQ connection failed: %s", exc)
                time.sleep(2)

    def _publish_to_rabbit(self, payload: Dict[str, Any]) -> None:
        body = json.dumps(payload)
        while True:
            try:
                self.rabbit_channel.basic_publish(
                    exchange="",
                    routing_key=self.config.rabbitmq_queue,
                    body=body,
                    properties=pika.BasicProperties(delivery_mode=2),
                )
                return
            except Exception as exc:
                logging.warning("RabbitMQ publish failed: %s", exc)
                self._connect_rabbit()

    def _report_metric(self, metric: str, value: float = 1.0, tags: Dict[str, str] | None = None) -> None:
        payload = {
            "service": "iot-controller",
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

    def handle_message(self, raw_payload: str) -> None:
        received_total.inc()
        with processing_seconds.time():
            try:
                incoming = json.loads(raw_payload)
            except json.JSONDecodeError as exc:
                invalid_total.inc()
                logging.warning(
                    "Invalid MQTT payload: json_decode_error=%s payload=%s",
                    str(exc),
                    raw_payload[:MAX_INVALID_PAYLOAD_LOG_CHARS],
                )
                self._report_metric("messages_total", tags={"type": "invalid"})
                return

            try:
                payload = RoomMqttPayload.model_validate(incoming)
            except ValidationError as exc:
                invalid_total.inc()
                logging.warning(
                    "Invalid MQTT payload: validation_error=%s payload=%s",
                    json.dumps(exc.errors(), ensure_ascii=True),
                    raw_payload[:MAX_INVALID_PAYLOAD_LOG_CHARS],
                )
                self._report_metric("messages_total", tags={"type": "invalid"})
                return

            outbound = payload.model_dump()
            # PyMongo mutates inserted dict by adding _id (ObjectId), so keep a separate copy for RabbitMQ JSON.
            self.mongo_collection.insert_one(dict(outbound))
            self._publish_to_rabbit(outbound)

            valid_total.inc()
            self._report_metric("messages_total", tags={"type": "valid"})


runtime = ControllerRuntime(cfg)


def on_connect(client: mqtt.Client, _userdata, _flags, rc: int) -> None:
    if rc == 0:
        logging.info("Connected to MQTT broker")
        client.subscribe(cfg.mqtt_topic, qos=2)
        logging.info("Subscribed to topic: %s", cfg.mqtt_topic)
    else:
        logging.error("MQTT connect failed with rc=%s", rc)


def on_message(_client: mqtt.Client, _userdata, msg: mqtt.MQTTMessage) -> None:
    runtime.handle_message(msg.payload.decode("utf-8"))


def main() -> None:
    start_http_server(cfg.local_metrics_port)

    mqtt_host = cfg.mqtt_broker.replace("tcp://", "")
    host, port_str = mqtt_host.split(":", maxsplit=1)
    port = int(port_str)

    client = mqtt.Client(client_id=cfg.mqtt_client_id, protocol=mqtt.MQTTv311)
    client.on_connect = on_connect
    client.on_message = on_message

    while True:
        try:
            client.connect(host, port, keepalive=60)
            client.loop_forever(retry_first_connection=True)
        except Exception as exc:
            logging.warning("MQTT loop failed: %s", exc)
            time.sleep(2)


if __name__ == "__main__":
    main()
