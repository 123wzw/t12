import uuid
import logging
import threading
import time
import requests
from datetime import datetime
from sqlalchemy import text

from services.db_pool import get_session
from services.redis_client import publish_task, get_client
from services.rate_limit import call_with_circuit_breaker, CircuitBreakerOpen
from services.grayscale_engine import get_rule, update_rule_status

logger = logging.getLogger(__name__)

TASK_CHANNEL = "upgrade:tasks"
ROLLBACK_CHANNEL = "upgrade:rollback"
DEVICE_MANAGER_URL = "http://device-manager:8081"

_monitor_running = False
_monitor_thread = None
MONITOR_INTERVAL = 30


class CanaryBatch:
    def __init__(self, id=None, rule_id=None, batch_index=None, device_ids=None,
                 total_count=0, status="pending", failure_threshold=15.0,
                 check_window_seconds=300):
        self.id = id or str(uuid.uuid4())
        self.rule_id = rule_id
        self.batch_index = batch_index
        self.device_ids = device_ids or []
        self.total_count = total_count
        self.succeeded_count = 0
        self.failed_count = 0
        self.status = status
        self.failure_threshold = failure_threshold
        self.check_window_seconds = check_window_seconds
        self.created_at = datetime.utcnow().isoformat()
        self.evaluated_at = None

    def to_dict(self):
        failure_rate = 0.0
        completed = self.succeeded_count + self.failed_count
        if completed > 0:
            failure_rate = (self.failed_count / completed) * 100

        return {
            "id": self.id,
            "rule_id": self.rule_id,
            "batch_index": self.batch_index,
            "total_count": self.total_count,
            "succeeded_count": self.succeeded_count,
            "failed_count": self.failed_count,
            "failure_rate": round(failure_rate, 2),
            "status": self.status,
            "failure_threshold": self.failure_threshold,
            "created_at": self.created_at,
            "evaluated_at": self.evaluated_at,
        }


def create_batch(rule_id, batch_index, device_ids, failure_threshold=15.0,
                 check_window_seconds=300):
    batch = CanaryBatch(
        rule_id=rule_id,
        batch_index=batch_index,
        device_ids=device_ids,
        total_count=len(device_ids),
        failure_threshold=failure_threshold,
        check_window_seconds=check_window_seconds,
    )

    def _create():
        with get_session() as session:
            session.execute(
                text("""
                    INSERT INTO canary_batches (
                        id, rule_id, batch_index, total_count, status,
                        failure_threshold, check_window_seconds, created_at
                    ) VALUES (
                        :id, :rule_id, :batch_index, :total_count, :status,
                        :failure_threshold, :check_window_seconds, :created_at
                    )
                """),
                {
                    "id": batch.id,
                    "rule_id": batch.rule_id,
                    "batch_index": batch.batch_index,
                    "total_count": batch.total_count,
                    "status": batch.status,
                    "failure_threshold": batch.failure_threshold,
                    "check_window_seconds": batch.check_window_seconds,
                    "created_at": batch.created_at,
                }
            )
            device_values = [
                {
                    "batch_id": batch.id,
                    "device_id": device_id,
                    "status": "pending",
                }
                for device_id in device_ids
            ]
            session.execute(
                text("""
                    INSERT INTO canary_batch_devices (batch_id, device_id, status)
                    VALUES (:batch_id, :device_id, :status)
                """),
                device_values,
            )

    try:
        call_with_circuit_breaker(_create)
    except CircuitBreakerOpen:
        raise ServiceUnavailable("Database circuit breaker open")

    logger.info("Created canary batch %s: rule=%s, batch=%d, devices=%d",
                batch.id, rule_id, batch_index, len(device_ids))
    return batch


def get_batch(batch_id):
    def _fetch():
        with get_session() as session:
            result = session.execute(
                text("""
                    SELECT id, rule_id, batch_index, total_count,
                           succeeded_count, failed_count, status,
                           failure_threshold, check_window_seconds,
                           created_at, evaluated_at
                    FROM canary_batches WHERE id = :id
                """),
                {"id": batch_id}
            )
            row = result.fetchone()
            if not row:
                return None

            device_result = session.execute(
                text("SELECT device_id, status FROM canary_batch_devices WHERE batch_id = :id"),
                {"id": batch_id}
            )
            devices = [{"device_id": r[0], "status": r[1]} for r in device_result.fetchall()]

            batch = CanaryBatch(
                id=row[0],
                rule_id=row[1],
                batch_index=row[2],
                total_count=row[3],
                status=row[6],
                failure_threshold=row[7],
                check_window_seconds=row[8],
            )
            batch.succeeded_count = row[4]
            batch.failed_count = row[5]
            batch.created_at = row[9]
            batch.evaluated_at = row[10]
            batch.device_ids = [d["device_id"] for d in devices]
            return batch

    try:
        return call_with_circuit_breaker(_fetch)
    except CircuitBreakerOpen:
        raise ServiceUnavailable("Database circuit breaker open")


def get_batches_for_rule(rule_id):
    def _fetch():
        with get_session() as session:
            result = session.execute(
                text("""
                    SELECT id, rule_id, batch_index, total_count,
                           succeeded_count, failed_count, status,
                           failure_threshold, check_window_seconds,
                           created_at, evaluated_at
                    FROM canary_batches
                    WHERE rule_id = :rule_id
                    ORDER BY batch_index ASC
                """),
                {"rule_id": rule_id}
            )
            batches = []
            for row in result.fetchall():
                batch = CanaryBatch(
                    id=row[0],
                    rule_id=row[1],
                    batch_index=row[2],
                    total_count=row[3],
                    status=row[6],
                    failure_threshold=row[7],
                    check_window_seconds=row[8],
                )
                batch.succeeded_count = row[4]
                batch.failed_count = row[5]
                batch.created_at = row[9]
                batch.evaluated_at = row[10]
                batches.append(batch.to_dict())
            return batches

    try:
        return call_with_circuit_breaker(_fetch)
    except CircuitBreakerOpen:
        raise ServiceUnavailable("Database circuit breaker open")


def dispatch_canary_batch(batch, firmware_id, target_version):
    def _update():
        with get_session() as session:
            session.execute(
                text("UPDATE canary_batches SET status = 'running' WHERE id = :id"),
                {"id": batch.id}
            )

    try:
        call_with_circuit_breaker(_update)
    except CircuitBreakerOpen:
        pass

    for device_id in batch.device_ids:
        task = {
            "task_id": str(uuid.uuid4()),
            "batch_id": batch.id,
            "rule_id": batch.rule_id,
            "device_id": device_id,
            "firmware_id": firmware_id,
            "target_version": target_version,
            "download_url": f"http://firmware-store:8082/api/firmware/{firmware_id}/download",
            "status": "pending",
            "created_at": datetime.utcnow().isoformat(),
        }
        try:
            publish_task(TASK_CHANNEL, task)
        except Exception as e:
            logger.error("Failed to dispatch task for device %s: %s", device_id, str(e))

    logger.info("Dispatched canary batch %s: %d devices", batch.id, len(batch.device_ids))


def check_batch_results(batch_id):
    batch = get_batch(batch_id)
    if not batch:
        return None

    def _count():
        with get_session() as session:
            result = session.execute(
                text("""
                    SELECT status, COUNT(*) as cnt
                    FROM canary_batch_devices
                    WHERE batch_id = :batch_id
                    GROUP BY status
                """),
                {"batch_id": batch_id}
            )
            counts = {}
            for row in result.fetchall():
                counts[row[0]] = row[1]
            return counts

    try:
        counts = call_with_circuit_breaker(_count)
    except CircuitBreakerOpen:
        return None

    succeeded = counts.get("succeeded", 0)
    failed = counts.get("failed", 0)
    total_resolved = succeeded + failed

    def _update():
        with get_session() as session:
            session.execute(
                text("""
                    UPDATE canary_batches
                    SET succeeded_count = :s, failed_count = :f
                    WHERE id = :id
                """),
                {"s": succeeded, "f": failed, "id": batch_id}
            )

    try:
        call_with_circuit_breaker(_update)
    except CircuitBreakerOpen:
        pass

    if total_resolved == 0:
        return {"status": "waiting", "failure_rate": 0.0}

    failure_rate = (failed / total_resolved) * 100
    all_done = total_resolved >= batch.total_count

    result = {
        "batch_id": batch_id,
        "rule_id": batch.rule_id,
        "total": batch.total_count,
        "succeeded": succeeded,
        "failed": failed,
        "failure_rate": round(failure_rate, 2),
        "failure_threshold": batch.failure_threshold,
        "all_done": all_done,
    }

    if failure_rate > batch.failure_threshold:
        logger.warning(
            "FAILURE THRESHOLD EXCEEDED: batch=%s, rate=%.1f%% > threshold=%.1f%%",
            batch_id, failure_rate, batch.failure_threshold
        )
        _trigger_rollback(batch)

    return result


def _trigger_rollback(batch):
    logger.critical("ROLLBACK TRIGGERED for batch %s (rule %s)", batch.id, batch.rule_id)

    def _mark_rolled_back():
        with get_session() as session:
            session.execute(
                text("UPDATE canary_batches SET status = 'rolled_back', evaluated_at = :at WHERE id = :id"),
                {"at": datetime.utcnow().isoformat(), "id": batch.id}
            )
            session.execute(
                text("""
                    UPDATE canary_batch_devices SET status = 'rolled_back'
                    WHERE batch_id = :batch_id AND status IN ('pending', 'dispatched')
                """),
                {"batch_id": batch.id}
            )

    try:
        call_with_circuit_breaker(_mark_rolled_back)
    except CircuitBreakerOpen:
        pass

    for device_id in batch.device_ids:
        rollback_task = {
            "task_id": str(uuid.uuid4()),
            "batch_id": batch.id,
            "rule_id": batch.rule_id,
            "device_id": device_id,
            "action": "rollback",
            "created_at": datetime.utcnow().isoformat(),
        }
        try:
            publish_task(ROLLBACK_CHANNEL, rollback_task)
        except Exception as e:
            logger.error("Failed to publish rollback for device %s: %s", device_id, str(e))

    update_rule_status(batch.rule_id, "rolled_back")
    logger.info("Rollback completed for batch %s", batch.id)


def mark_device_result(batch_id, device_id, result_status):
    valid_statuses = {"succeeded", "failed", "timeout"}
    if result_status not in valid_statuses:
        result_status = "failed"

    def _update():
        with get_session() as session:
            session.execute(
                text("""
                    UPDATE canary_batch_devices
                    SET status = :status, completed_at = :at
                    WHERE batch_id = :batch_id AND device_id = :device_id
                """),
                {
                    "status": result_status,
                    "at": datetime.utcnow().isoformat(),
                    "batch_id": batch_id,
                    "device_id": device_id,
                }
            )

    try:
        call_with_circuit_breaker(_update)
    except CircuitBreakerOpen:
        pass


def get_active_batches():
    def _fetch():
        with get_session() as session:
            result = session.execute(
                text("""
                    SELECT id, rule_id, batch_index, total_count,
                           succeeded_count, failed_count, status,
                           failure_threshold, check_window_seconds,
                           created_at
                    FROM canary_batches
                    WHERE status = 'running'
                """)
            )
            return [row[0] for row in result.fetchall()]

    try:
        return call_with_circuit_breaker(_fetch)
    except CircuitBreakerOpen:
        return []


def start_failure_monitor():
    global _monitor_running, _monitor_thread
    if _monitor_running:
        return

    _monitor_running = True
    _monitor_thread = threading.Thread(target=_monitor_loop, daemon=True)
    _monitor_thread.start()
    logger.info("Failure rate monitor started (interval=%ds)", MONITOR_INTERVAL)


def stop_failure_monitor():
    global _monitor_running
    _monitor_running = False


def _monitor_loop():
    while _monitor_running:
        try:
            active_batches = get_active_batches()
            for batch_id in active_batches:
                check_batch_results(batch_id)
        except Exception as e:
            logger.error("Monitor loop error: %s", str(e))

        time.sleep(MONITOR_INTERVAL)
    logger.info("Failure rate monitor stopped")


def start_result_listener():
    def listener():
        r = get_client()
        pubsub = r.pubsub()
        pubsub.subscribe("device:upgrade_result")
        logger.info("Subscribed to device:upgrade_result channel")

        for message in pubsub.listen():
            if message["type"] != "message":
                continue
            try:
                data = json.loads(message["data"])
                batch_id = data.get("batch_id")
                device_id = data.get("device_id")
                result_status = data.get("result", "failed")

                if batch_id and device_id:
                    mark_device_result(batch_id, device_id, result_status)
                    logger.info("Recorded result for device %s: %s (batch %s)",
                                device_id, result_status, batch_id)
            except Exception as e:
                logger.error("Result listener error: %s", str(e))

    thread = threading.Thread(target=listener, daemon=True)
    thread.start()
    logger.info("Upgrade result listener started")


class ServiceUnavailable(Exception):
    pass
