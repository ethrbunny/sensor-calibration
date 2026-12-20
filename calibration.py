#!/usr/bin/env python3

import json
import logging
import signal
import threading
import time

import requests
import paho.mqtt.client as mqtt


# --------------------------------------------------
# Configuration
# --------------------------------------------------

MQTT_HOST = "127.0.0.1"
MQTT_PORT = 1883
MQTT_INPUT_TOPIC = "sensors/#"
MQTT_OUTPUT_PREFIX = "calibrated"

DEVICE_REPO_URL = "http://127.0.0.1:5001/api/v1"
CONFIG_REFRESH_SECONDS = 300

CLIENT_ID = "sensor-calibration"

# --------------------------------------------------
# Logging
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

log = logging.getLogger("sensor-calibration")

# --------------------------------------------------
# State
# --------------------------------------------------

config_lock = threading.Lock()

device_configs = {
    "hardware": {},
    "topic": {},
    "device_id": {},
    "sensor": {}
}

running = True
unmatched_topics = set()


# --------------------------------------------------
# Helpers
# --------------------------------------------------

def output_topic_for(topic):
    return (
        MQTT_OUTPUT_PREFIX + "/" +
        topic.removeprefix("sensors/")
    )


def get_offsets(config):
    """Return calibration offsets, defaulting to zero."""

    calibration = config.get("calibration")

    if not calibration:
        calibration = (
            config.get("overrides", {}).get("calibration", {})
        )

    temperature = calibration.get("temperature", {})
    humidity = calibration.get("humidity", {})

    return (
        float(temperature.get("offset_c", 0.0)),
        float(humidity.get("offset_pct", 0.0))
    )


def is_sps30(topic, payload):
    """SPS30 is deliberately excluded from this processor."""

    source = str(payload.get("source", "")).lower()
    sensor = str(payload.get("sensor", "")).lower()

    return (
        topic.endswith("/sps30")
        or source == "sps30"
        or sensor == "sps30"
    )


# --------------------------------------------------
# Device Repository
# --------------------------------------------------

def load_device_configs():

    global device_configs

    try:
        response = requests.get(
            f"{DEVICE_REPO_URL}/devices",
            timeout=10
        )
        response.raise_for_status()

        devices = response.json().get("devices", [])

        new_configs = {
            "hardware": {},
            "topic": {},
            "device_id": {},
            "sensor": {}
        }

        failures = []

        for device in devices:

            hardware_id = device.get("hardware_id")

            if not hardware_id:
                continue

            try:
                response = requests.get(
                    f"{DEVICE_REPO_URL}/devices/{hardware_id}/config",
                    timeout=10
                )

                response.raise_for_status()

                result = response.json()
                config = result.get("config", {})

                mqtt_config = config.get("mqtt", {})

                sensor = config.get("sensor")
                topic = mqtt_config.get("topic")
                device_id = result.get("device_id")

                temperature_offset, humidity_offset = (
                    get_offsets(config)
                )

                entry = {
                    "hardware_id": hardware_id,
                    "device_id": device_id,
                    "sensor": sensor,
                    "topic": topic,
                    "topic_prefix": mqtt_config.get("topic_prefix"),
                    "temperature_offset": temperature_offset,
                    "humidity_offset": humidity_offset,
                    "version": result.get("version")
                }

                new_configs["hardware"][hardware_id.lower()] = entry

                if topic:
                    new_configs["topic"][topic] = entry

                if device_id:
                    new_configs["device_id"][device_id] = entry

                if sensor:
                    new_configs["sensor"].setdefault(
                        sensor, []
                    ).append(entry)

                log.info(
                    "Loaded %s: device=%s sensor=%s "
                    "temperature=%+.2f C humidity=%+.2f%% version=%s",
                    hardware_id,
                    device_id,
                    sensor,
                    temperature_offset,
                    humidity_offset,
                    result.get("version")
                )

            except Exception:
                failures.append(hardware_id)
                log.exception(
                    "Failed to load configuration for %s",
                    hardware_id
                )

        # Never replace a working configuration with a partial one.
        if failures:
            log.error(
                "Configuration refresh incomplete; "
                "retaining previous settings"
            )
            return False

        with config_lock:
            device_configs = new_configs

        log.info(
            "Configuration refresh complete: %d devices",
            len(new_configs["hardware"])
        )

        return True

    except Exception:
        log.exception(
            "Device Repository unavailable; "
            "retaining previous configuration"
        )
        return False


def refresh_loop():

    while running:
        time.sleep(CONFIG_REFRESH_SECONDS)

        if running:
            load_device_configs()


# --------------------------------------------------
# Device Identification
# --------------------------------------------------

def find_device(topic, payload):

    with config_lock:
        configs = device_configs

        # 1. Hardware ID is the strongest identifier.
        hardware_id = payload.get("hardware_id")

        if hardware_id:
            entry = configs["hardware"].get(
                str(hardware_id).lower()
            )

            if entry:
                return entry

        # 2. Exact configured MQTT topic.
        entry = configs["topic"].get(topic)

        if entry:
            return entry

        # 3. Match source or node against device ID.
        identity = (
            payload.get("source")
            or payload.get("node")
        )

        if identity:
            entry = configs["device_id"].get(str(identity))

            if entry:
                return entry

            # 4. Match sensor name, but only if unique.
            matches = configs["sensor"].get(
                str(identity), []
            )

            if len(matches) == 1:
                return matches[0]

    return None


# --------------------------------------------------
# MQTT
# --------------------------------------------------

def on_connect(client, userdata, flags, reason_code, properties):

    if reason_code == 0:
        log.info("Connected to MQTT broker")

        client.subscribe(MQTT_INPUT_TOPIC)

        log.info("Subscribed to %s", MQTT_INPUT_TOPIC)

    else:
        log.error("MQTT connection failed: %s", reason_code)


def on_message(client, userdata, message):

    topic = message.topic

    try:
        payload = json.loads(
            message.payload.decode("utf-8")
        )

        if not isinstance(payload, dict):
            log.warning(
                "Ignoring non-object JSON on %s",
                topic
            )
            return

        # SPS30 is intentionally excluded.
        if is_sps30(topic, payload):
            return

        device = find_device(topic, payload)

        output_topic = output_topic_for(topic)

        # Unknown devices pass through unchanged.
        if device is None:

            if topic not in unmatched_topics:
                log.warning(
                    "No device configuration matched %s "
                    "(source=%s hardware_id=%s); "
                    "passing through unchanged",
                    topic,
                    payload.get("source"),
                    payload.get("hardware_id")
                )

                unmatched_topics.add(topic)

            client.publish(
                output_topic,
                message.payload,
                qos=0,
                retain=False
            )

            return

        output = dict(payload)

        temperature_offset = device["temperature_offset"]
        humidity_offset = device["humidity_offset"]

        if "temperature" in payload:

            raw = float(payload["temperature"])

            output["temperature_raw"] = raw

            output["temperature"] = (
                raw + temperature_offset
            )

            output["temperature_offset_c"] = (
                temperature_offset
            )

        if "humidity" in payload:

            raw = float(payload["humidity"])

            output["humidity_raw"] = raw

            output["humidity"] = max(
                0.0,
                min(100.0, raw + humidity_offset)
            )

            output["humidity_offset_pct"] = (
                humidity_offset
            )

        client.publish(
            output_topic,
            json.dumps(output),
            qos=0,
            retain=False
        )

        log.debug(
            "Calibrated %s using %s",
            topic,
            device["hardware_id"]
        )

    except (ValueError, TypeError, json.JSONDecodeError):

        log.exception(
            "Invalid sensor payload on %s",
            topic
        )

    except Exception:

        log.exception(
            "Error processing message from %s",
            topic
        )


# --------------------------------------------------
# Shutdown
# --------------------------------------------------

def shutdown(signum, frame):

    global running

    running = False

    log.info("Shutdown requested")


signal.signal(signal.SIGTERM, shutdown)
signal.signal(signal.SIGINT, shutdown)


# --------------------------------------------------
# Main
# --------------------------------------------------

def main():

    load_device_configs()

    refresh_thread = threading.Thread(
        target=refresh_loop,
        daemon=True
    )

    refresh_thread.start()

    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=CLIENT_ID
    )

    client.on_connect = on_connect
    client.on_message = on_message

    log.info(
        "Connecting to MQTT at %s:%d",
        MQTT_HOST,
        MQTT_PORT
    )

    client.connect(
        MQTT_HOST,
        MQTT_PORT,
        keepalive=60
    )

    try:

        client.loop_start()

        while running:
            time.sleep(1)

    finally:

        client.loop_stop()
        client.disconnect()

        log.info("Calibration processor stopped")


if __name__ == "__main__":
    main()
