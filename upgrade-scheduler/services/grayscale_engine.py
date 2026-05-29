import uuid
import logging
import json
import hashlib
from datetime import datetime
from sqlalchemy import text

from services.db_pool import get_session
from services.rate_limit import call_with_circuit_breaker, CircuitBreakerOpen

logger = logging.getLogger(__name__)


class GrayscaleRule:
    def __init__(self, id=None, name=None, description=None, firmware_id=None,
                 target_version=None, region=None, hardware_version=None,
                 model=None, canary_percentage=10, failure_threshold=15.0,
                 check_window_seconds=300, max_batches=5, status="active"):
        self.id = id or str(uuid.uuid4())
        self.name = name
        self.description = description or ""
        self.firmware_id = firmware_id
        self.target_version = target_version
        self.region = region
        self.hardware_version = hardware_version
        self.model = model
        self.canary_percentage = canary_percentage
        self.failure_threshold = failure_threshold
        self.check_window_seconds = check_window_seconds
        self.max_batches = max_batches
        self.status = status
        self.created_at = datetime.utcnow().isoformat()

    def to_dict(self):
        return {
            "id": self.id,
            "name": self.name,
            "description": self.description,
            "firmware_id": self.firmware_id,
            "target_version": self.target_version,
            "region": self.region,
            "hardware_version": self.hardware_version,
            "model": self.model,
            "canary_percentage": self.canary_percentage,
            "failure_threshold": self.failure_threshold,
            "check_window_seconds": self.check_window_seconds,
            "max_batches": self.max_batches,
            "status": self.status,
            "created_at": self.created_at,
        }


def create_rule(name, firmware_id, target_version, region=None, hardware_version=None,
                model=None, canary_percentage=10, failure_threshold=15.0,
                check_window_seconds=300, max_batches=5, description=None):
    rule = GrayscaleRule(
        name=name,
        description=description,
        firmware_id=firmware_id,
        target_version=target_version,
        region=region,
        hardware_version=hardware_version,
        model=model,
        canary_percentage=canary_percentage,
        failure_threshold=failure_threshold,
        check_window_seconds=check_window_seconds,
        max_batches=max_batches,
    )

    def _create():
        with get_session() as session:
            session.execute(
                text("""
                    INSERT INTO grayscale_rules (
                        id, name, description, firmware_id, target_version,
                        region, hardware_version, model, canary_percentage,
                        failure_threshold, check_window_seconds, max_batches,
                        status, created_at
                    ) VALUES (
                        :id, :name, :description, :firmware_id, :target_version,
                        :region, :hardware_version, :model, :canary_percentage,
                        :failure_threshold, :check_window_seconds, :max_batches,
                        :status, :created_at
                    )
                """),
                {
                    "id": rule.id,
                    "name": rule.name,
                    "description": rule.description,
                    "firmware_id": rule.firmware_id,
                    "target_version": rule.target_version,
                    "region": rule.region,
                    "hardware_version": rule.hardware_version,
                    "model": rule.model,
                    "canary_percentage": rule.canary_percentage,
                    "failure_threshold": rule.failure_threshold,
                    "check_window_seconds": rule.check_window_seconds,
                    "max_batches": rule.max_batches,
                    "status": rule.status,
                    "created_at": rule.created_at,
                }
            )

    try:
        call_with_circuit_breaker(_create)
    except CircuitBreakerOpen:
        raise ServiceUnavailable("Database circuit breaker open")

    logger.info("Created grayscale rule %s: %s", rule.id, rule.name)
    return rule


def get_rule(rule_id):
    def _fetch():
        with get_session() as session:
            result = session.execute(
                text("""
                    SELECT id, name, description, firmware_id, target_version,
                           region, hardware_version, model, canary_percentage,
                           failure_threshold, check_window_seconds, max_batches,
                           status, created_at
                    FROM grayscale_rules WHERE id = :id
                """),
                {"id": rule_id}
            )
            row = result.fetchone()
            if not row:
                return None
            return GrayscaleRule(
                id=row[0], name=row[1], description=row[2], firmware_id=row[3],
                target_version=row[4], region=row[5], hardware_version=row[6],
                model=row[7], canary_percentage=row[8], failure_threshold=row[9],
                check_window_seconds=row[10], max_batches=row[11],
                status=row[12], created_at=row[13],
            )

    try:
        return call_with_circuit_breaker(_fetch)
    except CircuitBreakerOpen:
        raise ServiceUnavailable("Database circuit breaker open")


def list_rules(status_filter=None):
    def _fetch():
        with get_session() as session:
            query = """
                SELECT id, name, description, firmware_id, target_version,
                       region, hardware_version, model, canary_percentage,
                       failure_threshold, check_window_seconds, max_batches,
                       status, created_at
                FROM grayscale_rules
            """
            params = {}
            if status_filter:
                query += " WHERE status = :status"
                params["status"] = status_filter
            query += " ORDER BY created_at DESC"

            result = session.execute(text(query), params)
            rules = []
            for row in result.fetchall():
                rules.append(GrayscaleRule(
                    id=row[0], name=row[1], description=row[2], firmware_id=row[3],
                    target_version=row[4], region=row[5], hardware_version=row[6],
                    model=row[7], canary_percentage=row[8], failure_threshold=row[9],
                    check_window_seconds=row[10], max_batches=row[11],
                    status=row[12], created_at=row[13],
                ).to_dict())
            return rules

    try:
        return call_with_circuit_breaker(_fetch)
    except CircuitBreakerOpen:
        raise ServiceUnavailable("Database circuit breaker open")


def delete_rule(rule_id):
    def _delete():
        with get_session() as session:
            session.execute(
                text("DELETE FROM canary_batches WHERE rule_id = :id"),
                {"id": rule_id}
            )
            result = session.execute(
                text("DELETE FROM grayscale_rules WHERE id = :id RETURNING id"),
                {"id": rule_id}
            )
            return result.fetchone() is not None

    try:
        return call_with_circuit_breaker(_delete)
    except CircuitBreakerOpen:
        raise ServiceUnavailable("Database circuit breaker open")


def update_rule_status(rule_id, status):
    def _update():
        with get_session() as session:
            session.execute(
                text("UPDATE grayscale_rules SET status = :status WHERE id = :id"),
                {"id": rule_id, "status": status}
            )

    try:
        call_with_circuit_breaker(_update)
    except CircuitBreakerOpen:
        raise ServiceUnavailable("Database circuit breaker open")


def select_canary_devices(rule, all_devices, batch_index=0):
    matched = []
    for device in all_devices:
        if rule.region and device.get("region") != rule.region:
            continue
        if rule.hardware_version and device.get("hardware_version") != rule.hardware_version:
            continue
        if rule.model and device.get("model") != rule.model:
            continue
        matched.append(device)

    target_count = max(1, int(len(matched) * rule.canary_percentage / 100.0))

    selected = []
    for device in matched:
        device_id = device.get("id", "")
        hash_input = f"{rule.id}:{device_id}:{batch_index}"
        hash_val = int(hashlib.md5(hash_input.encode()).hexdigest(), 16)
        if hash_val % 100 < rule.canary_percentage:
            selected.append(device)
        if len(selected) >= target_count:
            break

    logger.info("Canary selection: %d/%d matched devices selected (rule=%s, batch=%d)",
                len(selected), len(matched), rule.id, batch_index)
    return [d["id"] for d in selected]


class ServiceUnavailable(Exception):
    pass
