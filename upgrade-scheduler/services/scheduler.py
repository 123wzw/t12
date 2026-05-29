import uuid
import logging
import json
import threading
import time
from datetime import datetime
from queue import Queue
from sqlalchemy import text

from services.redis_client import publish_task
from services.db_pool import get_session, get_pool_status
from services.rate_limit import (
    check_task_dispatch_rate,
    check_schedule_rate_limit,
    call_with_circuit_breaker,
    CircuitBreakerOpen,
)

logger = logging.getLogger(__name__)

TASK_CHANNEL = "upgrade:tasks"
TASK_QUEUE_KEY = "upgrade:task_queue"
BATCH_PROCESS_SIZE = 50

_dispatch_queue = Queue(maxsize=10000)
_worker_running = False
_worker_thread = None


class UpgradeSchedule:
    def __init__(self, id=None, device_ids=None, firmware_id=None, target_version=None,
                 strategy="rolling", batch_size=10, scheduled_at=None, status="pending"):
        self.id = id or str(uuid.uuid4())
        self.device_ids = device_ids or []
        self.firmware_id = firmware_id
        self.target_version = target_version
        self.strategy = strategy
        self.batch_size = batch_size
        self.scheduled_at = scheduled_at or datetime.utcnow().isoformat()
        self.status = status
        self.created_at = datetime.utcnow().isoformat()

    def to_dict(self):
        return {
            "id": self.id,
            "device_ids_count": len(self.device_ids),
            "firmware_id": self.firmware_id,
            "target_version": self.target_version,
            "strategy": self.strategy,
            "batch_size": self.batch_size,
            "scheduled_at": self.scheduled_at,
            "status": self.status,
            "created_at": self.created_at,
        }


def create_schedule(device_ids, firmware_id, target_version, strategy="rolling",
                    batch_size=10, scheduled_at=None):
    allowed, wait = check_schedule_rate_limit()
    if not allowed:
        raise RateLimitError(f"Rate limited, retry after {wait:.2f}s")

    schedule = UpgradeSchedule(
        device_ids=device_ids,
        firmware_id=firmware_id,
        target_version=target_version,
        strategy=strategy,
        batch_size=batch_size,
        scheduled_at=scheduled_at,
    )

    def _create():
        with get_session() as session:
            session.execute(
                text("""
                    INSERT INTO schedules (id, firmware_id, target_version, strategy, 
                                          batch_size, status, scheduled_at, created_at)
                    VALUES (:id, :firmware_id, :target_version, :strategy, 
                            :batch_size, :status, :scheduled_at, :created_at)
                """),
                {
                    "id": schedule.id,
                    "firmware_id": schedule.firmware_id,
                    "target_version": schedule.target_version,
                    "strategy": schedule.strategy,
                    "batch_size": schedule.batch_size,
                    "status": schedule.status,
                    "scheduled_at": schedule.scheduled_at,
                    "created_at": schedule.created_at,
                }
            )

            device_values = [
                {"schedule_id": schedule.id, "device_id": device_id, "status": "pending"}
                for device_id in device_ids
            ]
            session.execute(
                text("""
                    INSERT INTO schedule_devices (schedule_id, device_id, status)
                    VALUES (:schedule_id, :device_id, :status)
                """),
                device_values,
            )

    try:
        call_with_circuit_breaker(_create)
    except CircuitBreakerOpen:
        raise ServiceUnavailable("Database circuit breaker open, please retry later")

    logger.info("Created schedule %s for %d devices", schedule.id, len(device_ids))
    return schedule


def execute_schedule(schedule_id):
    schedule = get_schedule(schedule_id)
    if not schedule:
        return None

    def _update_status():
        with get_session() as session:
            session.execute(
                text("UPDATE schedules SET status = 'dispatched' WHERE id = :id"),
                {"id": schedule_id}
            )

    try:
        call_with_circuit_breaker(_update_status)
    except CircuitBreakerOpen:
        logger.warning("Circuit open, dispatching to queue anyway: %s", schedule_id)

    device_ids = _get_schedule_devices(schedule_id)

    if schedule.strategy == "rolling":
        _dispatch_rolling(schedule, device_ids)
    elif schedule.strategy == "batch":
        _dispatch_batch(schedule, device_ids)
    else:
        _dispatch_immediate(schedule, device_ids)

    schedule.status = "dispatched"
    return schedule


def _get_schedule_devices(schedule_id):
    def _fetch():
        with get_session() as session:
            result = session.execute(
                text("SELECT device_id FROM schedule_devices WHERE schedule_id = :id AND status = 'pending'"),
                {"id": schedule_id}
            )
            return [row[0] for row in result.fetchall()]

    try:
        return call_with_circuit_breaker(_fetch)
    except CircuitBreakerOpen:
        logger.error("Circuit open, cannot fetch devices for %s", schedule_id)
        return []


def _dispatch_rolling(schedule, device_ids):
    for device_id in device_ids:
        _enqueue_task(schedule, device_id)
    logger.info("Rolling dispatch: %d tasks enqueued for %s", len(device_ids), schedule.id)


def _dispatch_batch(schedule, device_ids):
    batch = device_ids[:schedule.batch_size]
    for device_id in batch:
        _enqueue_task(schedule, device_id)
    logger.info("Batch dispatch: %d tasks enqueued for %s", len(batch), schedule.id)


def _dispatch_immediate(schedule, device_ids):
    for device_id in device_ids:
        _enqueue_task(schedule, device_id)
    logger.info("Immediate dispatch: %d tasks enqueued for %s", len(device_ids), schedule.id)


def _enqueue_task(schedule, device_id):
    task = {
        "task_id": str(uuid.uuid4()),
        "schedule_id": schedule.id,
        "device_id": device_id,
        "firmware_id": schedule.firmware_id,
        "target_version": schedule.target_version,
        "download_url": f"http://firmware-store:8082/api/firmware/{schedule.firmware_id}/download",
        "status": "pending",
        "created_at": datetime.utcnow().isoformat(),
        "enqueued_at": datetime.utcnow().isoformat(),
    }

    try:
        _dispatch_queue.put_nowait(task)
    except Queue.Full:
        logger.error("Dispatch queue full, dropping task for device %s", device_id)


def _worker_loop():
    logger.info("Task dispatch worker started")
    while _worker_running:
        batch = []
        try:
            while len(batch) < BATCH_PROCESS_SIZE:
                allowed, wait = check_task_dispatch_rate()
                if not allowed:
                    time.sleep(min(wait, 0.1))
                    continue

                try:
                    task = _dispatch_queue.get(timeout=0.1)
                    batch.append(task)
                except:
                    break

            if batch:
                _publish_batch(batch)

        except Exception as e:
            logger.error("Worker loop error: %s", str(e))
            time.sleep(0.5)

    logger.info("Task dispatch worker stopped")


def _publish_batch(tasks):
    for task in tasks:
        try:
            publish_task(TASK_CHANNEL, task)
            _update_device_status(task)
        except Exception as e:
            logger.error("Failed to publish task %s: %s", task.get("task_id"), str(e))
            try:
                _dispatch_queue.put_nowait(task)
            except:
                pass


def _update_device_status(task):
    def _update():
        with get_session() as session:
            session.execute(
                text("""
                    UPDATE schedule_devices 
                    SET status = 'dispatched', attempted_at = :at, retry_count = retry_count + 1
                    WHERE schedule_id = :schedule_id AND device_id = :device_id
                """),
                {
                    "at": datetime.utcnow().isoformat(),
                    "schedule_id": task["schedule_id"],
                    "device_id": task["device_id"],
                }
            )

    try:
        call_with_circuit_breaker(_update)
    except Exception as e:
        logger.debug("Status update failed (non-critical): %s", str(e))


def start_dispatch_worker():
    global _worker_running, _worker_thread
    if _worker_running:
        return

    _worker_running = True
    _worker_thread = threading.Thread(target=_worker_loop, daemon=True)
    _worker_thread.start()


def stop_dispatch_worker():
    global _worker_running
    _worker_running = False


def get_schedule(schedule_id):
    def _fetch():
        with get_session() as session:
            result = session.execute(
                text("""
                    SELECT id, firmware_id, target_version, strategy, 
                           batch_size, status, scheduled_at, created_at
                    FROM schedules WHERE id = :id
                """),
                {"id": schedule_id}
            )
            row = result.fetchone()
            if not row:
                return None

            device_result = session.execute(
                text("SELECT device_id FROM schedule_devices WHERE schedule_id = :id"),
                {"id": schedule_id}
            )
            device_ids = [r[0] for r in device_result.fetchall()]

            return UpgradeSchedule(
                id=row[0],
                device_ids=device_ids,
                firmware_id=row[1],
                target_version=row[2],
                strategy=row[3],
                batch_size=row[4],
                status=row[5],
                scheduled_at=row[6],
            )

    try:
        return call_with_circuit_breaker(_fetch)
    except CircuitBreakerOpen:
        raise ServiceUnavailable("Database circuit breaker open")


def list_schedules():
    def _fetch():
        with get_session() as session:
            result = session.execute(text("""
                SELECT id, firmware_id, target_version, strategy, 
                       batch_size, status, scheduled_at, created_at
                FROM schedules ORDER BY created_at DESC LIMIT 100
            """))
            schedules = []
            for row in result.fetchall():
                schedules.append({
                    "id": row[0],
                    "firmware_id": row[1],
                    "target_version": row[2],
                    "strategy": row[3],
                    "batch_size": row[4],
                    "status": row[5],
                    "scheduled_at": row[6],
                    "created_at": row[7],
                })
            return schedules

    try:
        return call_with_circuit_breaker(_fetch)
    except CircuitBreakerOpen:
        raise ServiceUnavailable("Database circuit breaker open")


def delete_schedule(schedule_id):
    def _delete():
        with get_session() as session:
            session.execute(
                text("DELETE FROM schedule_devices WHERE schedule_id = :id"),
                {"id": schedule_id}
            )
            result = session.execute(
                text("DELETE FROM schedules WHERE id = :id RETURNING id"),
                {"id": schedule_id}
            )
            return result.fetchone() is not None

    try:
        return call_with_circuit_breaker(_delete)
    except CircuitBreakerOpen:
        raise ServiceUnavailable("Database circuit breaker open")


def get_system_status():
    return {
        "queue_size": _dispatch_queue.qsize(),
        "db_pool": get_pool_status(),
    }


class RateLimitError(Exception):
    pass


class ServiceUnavailable(Exception):
    pass
