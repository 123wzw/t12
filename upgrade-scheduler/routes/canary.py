from flask import Blueprint, request, jsonify
from services.grayscale_engine import (
    create_rule,
    get_rule,
    list_rules,
    delete_rule,
    update_rule_status,
    ServiceUnavailable as GrayscaleUnavailable,
)
from services.canary_executor import (
    execute_canary,
    get_canary_status,
    CanaryError,
)
from services.rollback_monitor import (
    get_batch,
    get_batches_for_rule,
    check_batch_results,
)

canary_bp = Blueprint("canary", __name__, url_prefix="/api/canary")


@canary_bp.errorhandler(GrayscaleUnavailable)
@canary_bp.errorhandler(CanaryError)
def handle_errors(e):
    if isinstance(e, CanaryError):
        return jsonify({"error": str(e)}), 409
    return jsonify({"error": str(e)}), 503


@canary_bp.route("/rules", methods=["POST"])
def create_grayscale_rule():
    data = request.get_json()
    if not data:
        return jsonify({"error": "Request body is required"}), 400

    name = data.get("name")
    firmware_id = data.get("firmware_id")
    target_version = data.get("target_version")

    if not name or not firmware_id or not target_version:
        return jsonify({"error": "name, firmware_id, and target_version are required"}), 400

    try:
        rule = create_rule(
            name=name,
            firmware_id=firmware_id,
            target_version=target_version,
            region=data.get("region"),
            hardware_version=data.get("hardware_version"),
            model=data.get("model"),
            canary_percentage=data.get("canary_percentage", 10),
            failure_threshold=data.get("failure_threshold", 15.0),
            check_window_seconds=data.get("check_window_seconds", 300),
            max_batches=data.get("max_batches", 5),
            description=data.get("description"),
        )
        return jsonify(rule.to_dict()), 201
    except GrayscaleUnavailable as e:
        return jsonify({"error": str(e)}), 503


@canary_bp.route("/rules", methods=["GET"])
def list_grayscale_rules():
    status_filter = request.args.get("status")
    try:
        rules = list_rules(status_filter=status_filter)
        return jsonify(rules)
    except GrayscaleUnavailable as e:
        return jsonify({"error": str(e)}), 503


@canary_bp.route("/rules/<rule_id>", methods=["GET"])
def get_grayscale_rule(rule_id):
    try:
        rule = get_rule(rule_id)
        if not rule:
            return jsonify({"error": "Rule not found"}), 404
        return jsonify(rule.to_dict())
    except GrayscaleUnavailable as e:
        return jsonify({"error": str(e)}), 503


@canary_bp.route("/rules/<rule_id>", methods=["DELETE"])
def delete_grayscale_rule(rule_id):
    try:
        if delete_rule(rule_id):
            return jsonify({"message": "Rule deleted"})
        return jsonify({"error": "Rule not found"}), 404
    except GrayscaleUnavailable as e:
        return jsonify({"error": str(e)}), 503


@canary_bp.route("/rules/<rule_id>/activate", methods=["POST"])
def activate_rule(rule_id):
    try:
        update_rule_status(rule_id, "active")
        return jsonify({"message": "Rule activated"})
    except GrayscaleUnavailable as e:
        return jsonify({"error": str(e)}), 503


@canary_bp.route("/rules/<rule_id>/pause", methods=["POST"])
def pause_rule(rule_id):
    try:
        update_rule_status(rule_id, "paused")
        return jsonify({"message": "Rule paused"})
    except GrayscaleUnavailable as e:
        return jsonify({"error": str(e)}), 503


@canary_bp.route("/rules/<rule_id>/execute", methods=["POST"])
def execute_canary_release(rule_id):
    try:
        result = execute_canary(rule_id)
        if result is None:
            return jsonify({"error": "Rule not found"}), 404
        return jsonify(result)
    except CanaryError as e:
        return jsonify({"error": str(e)}), 409
    except GrayscaleUnavailable as e:
        return jsonify({"error": str(e)}), 503


@canary_bp.route("/rules/<rule_id>/status", methods=["GET"])
def canary_status(rule_id):
    try:
        status = get_canary_status(rule_id)
        if status is None:
            return jsonify({"error": "Rule not found"}), 404
        return jsonify(status)
    except GrayscaleUnavailable as e:
        return jsonify({"error": str(e)}), 503


@canary_bp.route("/batches/<batch_id>", methods=["GET"])
def get_canary_batch(batch_id):
    try:
        batch = get_batch(batch_id)
        if not batch:
            return jsonify({"error": "Batch not found"}), 404
        return jsonify(batch.to_dict())
    except GrayscaleUnavailable as e:
        return jsonify({"error": str(e)}), 503


@canary_bp.route("/batches/<batch_id>/check", methods=["POST"])
def check_batch(batch_id):
    try:
        result = check_batch_results(batch_id)
        if result is None:
            return jsonify({"error": "Batch not found"}), 404
        return jsonify(result)
    except GrayscaleUnavailable as e:
        return jsonify({"error": str(e)}), 503


@canary_bp.route("/rules/<rule_id>/batches", methods=["GET"])
def list_rule_batches(rule_id):
    try:
        batches = get_batches_for_rule(rule_id)
        return jsonify(batches)
    except GrayscaleUnavailable as e:
        return jsonify({"error": str(e)}), 503
