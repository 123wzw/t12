from flask import Blueprint, request, jsonify
from services.scheduler import (
    create_schedule,
    execute_schedule,
    get_schedule,
    list_schedules,
    delete_schedule,
    get_system_status,
    RateLimitError,
    ServiceUnavailable,
)

schedule_bp = Blueprint("schedule", __name__, url_prefix="/api/schedules")


@schedule_bp.errorhandler(RateLimitError)
def handle_rate_limit(e):
    return jsonify({"error": str(e)}), 429


@schedule_bp.errorhandler(ServiceUnavailable)
def handle_service_unavailable(e):
    return jsonify({"error": str(e)}), 503


@schedule_bp.route("/", methods=["POST"])
def create():
    data = request.get_json()
    if not data:
        return jsonify({"error": "Request body is required"}), 400

    device_ids = data.get("device_ids")
    firmware_id = data.get("firmware_id")
    target_version = data.get("target_version")

    if not device_ids or not firmware_id or not target_version:
        return jsonify({"error": "device_ids, firmware_id, and target_version are required"}), 400

    strategy = data.get("strategy", "rolling")
    batch_size = data.get("batch_size", 10)
    scheduled_at = data.get("scheduled_at")

    try:
        schedule = create_schedule(
            device_ids=device_ids,
            firmware_id=firmware_id,
            target_version=target_version,
            strategy=strategy,
            batch_size=batch_size,
            scheduled_at=scheduled_at,
        )
        return jsonify(schedule.to_dict()), 201
    except RateLimitError as e:
        return jsonify({"error": str(e)}), 429
    except ServiceUnavailable as e:
        return jsonify({"error": str(e)}), 503


@schedule_bp.route("/", methods=["GET"])
def list_all():
    try:
        result = list_schedules()
        return jsonify(result)
    except ServiceUnavailable as e:
        return jsonify({"error": str(e)}), 503


@schedule_bp.route("/status", methods=["GET"])
def status():
    return jsonify(get_system_status())


@schedule_bp.route("/<schedule_id>", methods=["GET"])
def get_one(schedule_id):
    try:
        schedule = get_schedule(schedule_id)
        if not schedule:
            return jsonify({"error": "Schedule not found"}), 404
        return jsonify(schedule.to_dict())
    except ServiceUnavailable as e:
        return jsonify({"error": str(e)}), 503


@schedule_bp.route("/<schedule_id>/execute", methods=["POST"])
def execute(schedule_id):
    try:
        schedule = execute_schedule(schedule_id)
        if not schedule:
            return jsonify({"error": "Schedule not found"}), 404
        return jsonify(schedule.to_dict())
    except ServiceUnavailable as e:
        return jsonify({"error": str(e)}), 503


@schedule_bp.route("/<schedule_id>", methods=["DELETE"])
def delete(schedule_id):
    try:
        if delete_schedule(schedule_id):
            return jsonify({"message": "Schedule deleted"})
        return jsonify({"error": "Schedule not found"}), 404
    except ServiceUnavailable as e:
        return jsonify({"error": str(e)}), 503
