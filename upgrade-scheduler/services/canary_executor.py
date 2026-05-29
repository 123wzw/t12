import logging
import requests
from datetime import datetime

from services.grayscale_engine import get_rule, select_canary_devices
from services.rollback_monitor import (
    create_batch,
    dispatch_canary_batch,
    check_batch_results,
    get_batches_for_rule,
    ServiceUnavailable,
)

logger = logging.getLogger(__name__)

DEVICE_MANAGER_URL = "http://device-manager:8081"


def execute_canary(rule_id):
    rule = get_rule(rule_id)
    if not rule:
        return None

    if rule.status == "rolled_back":
        raise CanaryError("Cannot execute: rule has been rolled back")
    if rule.status == "completed":
        raise CanaryError("Cannot execute: rule already completed")

    all_devices = _fetch_matching_devices(rule)
    if not all_devices:
        raise CanaryError("No devices match the grayscale rule criteria")

    batches = get_batches_for_rule(rule_id)
    completed_batches = [b for b in batches if b["status"] in ("succeeded", "completed")]
    running_batches = [b for b in batches if b["status"] == "running"]
    rolled_back_batches = [b for b in batches if b["status"] == "rolled_back"]

    if rolled_back_batches:
        raise CanaryError("Cannot proceed: previous batch was rolled back due to high failure rate")

    if running_batches:
        for rb in running_batches:
            check_batch_results(rb["id"])
        return {
            "status": "monitoring",
            "message": "Active batch is being monitored",
            "running_batches": running_batches,
        }

    next_batch_index = len(completed_batches)
    if next_batch_index >= rule.max_batches:
        return {
            "status": "completed",
            "message": "All canary batches completed successfully",
            "completed_batches": len(completed_batches),
        }

    for cb in completed_batches:
        if cb.get("failure_rate", 0) > rule.failure_threshold:
            raise CanaryError("Cannot proceed: previous batch exceeded failure threshold")

    device_ids = select_canary_devices(rule, all_devices, batch_index=next_batch_index)
    if not device_ids:
        raise CanaryError("No devices selected for canary batch")

    batch = create_batch(
        rule_id=rule_id,
        batch_index=next_batch_index,
        device_ids=device_ids,
        failure_threshold=rule.failure_threshold,
        check_window_seconds=rule.check_window_seconds,
    )

    dispatch_canary_batch(batch, rule.firmware_id, rule.target_version)

    logger.info("Canary batch %d dispatched for rule %s: %d devices",
                next_batch_index, rule_id, len(device_ids))

    return {
        "status": "dispatched",
        "batch_id": batch.id,
        "batch_index": next_batch_index,
        "device_count": len(device_ids),
        "max_batches": rule.max_batches,
        "completed_batches": len(completed_batches),
        "canary_percentage": rule.canary_percentage,
        "failure_threshold": rule.failure_threshold,
    }


def get_canary_status(rule_id):
    rule = get_rule(rule_id)
    if not rule:
        return None

    batches = get_batches_for_rule(rule_id)
    total_succeeded = sum(b.get("succeeded_count", 0) for b in batches)
    total_failed = sum(b.get("failed_count", 0) for b in batches)
    total_devices = sum(b.get("total_count", 0) for b in batches)

    running = [b for b in batches if b["status"] == "running"]
    completed = [b for b in batches if b["status"] in ("succeeded", "completed")]
    rolled_back = [b for b in batches if b["status"] == "rolled_back"]

    overall_failure_rate = 0.0
    if total_succeeded + total_failed > 0:
        overall_failure_rate = round(
            (total_failed / (total_succeeded + total_failed)) * 100, 2
        )

    return {
        "rule_id": rule_id,
        "rule_name": rule.name,
        "rule_status": rule.status,
        "total_batches": len(batches),
        "running_batches": len(running),
        "completed_batches": len(completed),
        "rolled_back_batches": len(rolled_back),
        "total_devices": total_devices,
        "total_succeeded": total_succeeded,
        "total_failed": total_failed,
        "overall_failure_rate": overall_failure_rate,
        "failure_threshold": rule.failure_threshold,
        "batches": batches,
    }


def _fetch_matching_devices(rule):
    try:
        params = {}
        if rule.region:
            params["region"] = rule.region
        if rule.hardware_version:
            params["hardware_version"] = rule.hardware_version
        if rule.model:
            params["model"] = rule.model

        resp = requests.get(
            f"{DEVICE_MANAGER_URL}/api/devices",
            params=params,
            timeout=10,
        )
        if resp.status_code == 200:
            return resp.json()
        logger.error("Failed to fetch devices: HTTP %d", resp.status_code)
        return []
    except requests.RequestException as e:
        logger.error("Device-Manager unreachable: %s", str(e))
        return []


class CanaryError(Exception):
    pass
