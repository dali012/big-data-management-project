import os
import threading

from flask import Flask, jsonify, request

from producer import build_event, kafka_producer_from_env, run_generator, send_event

app = Flask(__name__)
producer = kafka_producer_from_env()
TOPIC = os.getenv("KAFKA_TOPIC", "user_events")


@app.get("/health")
def health() -> tuple[dict, int]:
    return {"status": "ok"}, 200


@app.post("/event")
def publish_event():
    payload = request.get_json(silent=True) or {}
    event = build_event(
        user_id=payload.get("user_id"),
        product_id=payload.get("product_id"),
        event_type=payload.get("event_type"),
    )
    send_event(producer, event, TOPIC)
    return jsonify(event), 201


@app.get("/simulate/<user_id>/<product_id>")
def simulate_event(user_id: str, product_id: str):
    event_type = request.args.get("event_type", "product_view")
    event = build_event(user_id=user_id, product_id=product_id, event_type=event_type)
    send_event(producer, event, TOPIC)
    return jsonify(event), 200


def start_background_generator() -> None:
    worker = threading.Thread(target=run_generator, daemon=True)
    worker.start()


if __name__ == "__main__":
    auto_generate = os.getenv("AUTO_GENERATE", "false").lower() == "true"
    if auto_generate:
        start_background_generator()

    app.run(host="0.0.0.0", port=5000)
