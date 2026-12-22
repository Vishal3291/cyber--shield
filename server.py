import os
import time
import threading
from datetime import datetime, timezone

from flask import Flask, Response, jsonify, render_template
import paho.mqtt.client as mqtt
from dotenv import load_dotenv

load_dotenv()

app = Flask(__name__)

MQTT_HOST = os.getenv("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")
MQTT_TOPIC = os.getenv(
    "MQTT_TOPIC",
    "cyber--shield/+/screen/frame"
)

MAX_FRAME_SIZE = int(os.getenv("MAX_FRAME_SIZE", "1000000"))

HTTP_HOST = os.getenv("HTTP_HOST", "127.0.0.1")
HTTP_PORT = int(os.getenv("HTTP_PORT", "5000"))

# Latest frame for each authorized device.
frames = {}
device_status = {}
lock = threading.Lock()


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print("[MQTT] Connected to Mosquitto")
        client.subscribe(MQTT_TOPIC, qos=0)
        print("[MQTT] Subscribed:", MQTT_TOPIC)
    else:
        print("[MQTT] Connection failed:", reason_code)


def on_message(client, userdata, message):
    parts = message.topic.split("/")

    # Expected topic:
    # cybershield/DEVICE_ID/screen/frame
    if (
        len(parts) != 4
        or parts[0] != "cyber--shield"
        or parts[2] != "screen"
        or parts[3] != "frame"
    ):
        return

    device_id = parts[1]
    image_data = message.payload

    if not device_id or len(image_data) > MAX_FRAME_SIZE:
        return

    # Accept JPEG images only.
    if not image_data.startswith(b"\xff\xd8"):
        return

    with lock:
        frames[device_id] = image_data
        device_status[device_id] = {
            "last_seen": datetime.now(timezone.utc).isoformat(),
            "bytes": len(image_data)
        }


def create_mqtt_client():
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="cybershield-screen-receiver"
    )

    if MQTT_USERNAME:
        client.username_pw_set(
            MQTT_USERNAME,
            MQTT_PASSWORD
        )

    client.on_connect = on_connect
    client.on_message = on_message

    return client


@app.route("/")
def dashboard():
    return render_template("index.html")


@app.route("/api/devices")
def devices():
    with lock:
        return jsonify({
            "devices": device_status
        })


@app.route("/stream/<device_id>")
def screen_stream(device_id):

    def generate():
        while True:
            with lock:
                frame = frames.get(device_id)

            if frame:
                yield (
                    b"--frame\r\n"
                    b"Content-Type: image/jpeg\r\n\r\n"
                    + frame
                    + b"\r\n"
                )

            time.sleep(0.1)

    return Response(
        generate(),
        mimetype="multipart/x-mixed-replace; boundary=frame"
    )


@app.route("/health")
def health():
    return jsonify({
        "status": "running",
        "mqtt_host": MQTT_HOST,
        "mqtt_port": MQTT_PORT
    })


if __name__ == "__main__":
    mqtt_client = create_mqtt_client()

    mqtt_client.connect(
        MQTT_HOST,
        MQTT_PORT,
        keepalive=60
    )

    mqtt_client.loop_start()

    print("[cyber--shield] Screen receiver starting")

    try:
        app.run(
            host=HTTP_HOST,
            port=HTTP_PORT,
            threaded=True,
            debug=False
        )
    finally:
        mqtt_client.loop_stop()
        mqtt_client.disconnect()