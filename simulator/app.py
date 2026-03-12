import json
import os
import random
import time
from dataclasses import dataclass

import paho.mqtt.client as mqtt


@dataclass
class Config:
    broker_host: str = os.getenv("MQTT_BROKER_HOST", "localhost")
    broker_port: int = int(os.getenv("MQTT_BROKER_PORT", "1883"))
    topic: str = os.getenv("MQTT_TOPIC", "room/telemetry")
    device_count: int = int(os.getenv("DEVICE_COUNT", "20"))
    publish_hz: float = float(os.getenv("PUBLISH_HZ", "1"))
    anomaly_rate: float = float(os.getenv("ANOMALY_RATE", "0.05"))
    drop_packets_n: int = int(os.getenv("DROP_PACKETS_N", "0"))


def generate_reading(device_id: int, anomaly_rate: float) -> dict:
    humidity = random.uniform(35.0, 55.0)
    room_temp = random.uniform(20.0, 25.0)

    if random.random() < anomaly_rate:
        if random.random() < 0.5:
            humidity = random.choice([random.uniform(0.0, 15.0), random.uniform(85.0, 100.0)])
        else:
            room_temp = random.choice([random.uniform(0.0, 10.0), random.uniform(33.0, 45.0)])

    return {
        "deviceId": device_id,
        "humidity": humidity,
        "roomTemp": room_temp,
        "timestamp": int(time.time() * 1000),
    }


def main() -> None:
    cfg = Config()
    client = mqtt.Client(client_id=f"simulator-{int(time.time())}", protocol=mqtt.MQTTv311)
    drop_budget = {device_id: cfg.drop_packets_n for device_id in range(1, cfg.device_count + 1)}
    sleep_seconds = 1.0 / max(cfg.publish_hz, 0.1)

    while True:
        try:
            client.connect(cfg.broker_host, cfg.broker_port, keepalive=60)
            client.loop_start()
            while True:
                for device_id in range(1, cfg.device_count + 1):
                    if drop_budget[device_id] > 0 and random.random() < 0.2:
                        drop_budget[device_id] -= 1
                        continue

                    payload = generate_reading(device_id, cfg.anomaly_rate)
                    client.publish(cfg.topic, json.dumps(payload), qos=2)

                time.sleep(sleep_seconds)
        except Exception:
            client.loop_stop()
            time.sleep(2)


if __name__ == "__main__":
    main()
