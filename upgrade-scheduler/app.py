import os
import logging
import threading
import signal

from flask import Flask, jsonify
from routes.schedule import schedule_bp
from routes.canary import canary_bp
from services.redis_client import get_client, subscribe
from services.db_pool import init_db, get_pool_status
from services.scheduler import start_dispatch_worker, stop_dispatch_worker, get_system_status
from services.rollback_monitor import start_failure_monitor, stop_failure_monitor, start_result_listener

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


def create_app():
    app = Flask(__name__)
    app.register_blueprint(schedule_bp)
    app.register_blueprint(canary_bp)

    @app.route("/health", methods=["GET"])
    def health():
        return jsonify({
            "status": "ok",
            "service": "upgrade-scheduler",
            "db_pool": get_pool_status(),
        })

    @app.route("/api/status", methods=["GET"])
    def system_status():
        return jsonify(get_system_status())

    return app


def start_event_listener():
    def listener():
        pubsub = subscribe("firmware:events")
        logger.info("Subscribed to firmware:events channel")
        for message in pubsub.listen():
            if message["type"] == "message":
                logger.info("Received firmware event: %s", message["data"])

    thread = threading.Thread(target=listener, daemon=True)
    thread.start()


def handle_shutdown(signum, frame):
    logger.info("Received shutdown signal %d", signum)
    stop_dispatch_worker()
    stop_failure_monitor()
    logger.info("Shutdown complete")
    os._exit(0)


if __name__ == "__main__":
    os.makedirs("./data", exist_ok=True)

    get_client()
    init_db()
    start_dispatch_worker()
    start_failure_monitor()
    start_result_listener()
    start_event_listener()

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    port = int(os.environ.get("US_HTTP_PORT", "8083"))
    app = create_app()
    logger.info("Upgrade-Scheduler starting on port %d", port)
    app.run(host="0.0.0.0", port=port, threaded=True)
