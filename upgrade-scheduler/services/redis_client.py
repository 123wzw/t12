import os
import redis
import json
import logging

logger = logging.getLogger(__name__)

_client = None


def get_client():
    global _client
    if _client is not None:
        return _client

    host = os.environ.get("US_REDIS_HOST", "localhost")
    port = int(os.environ.get("US_REDIS_PORT", "6379"))

    _client = redis.Redis(host=host, port=port, decode_responses=True)
    try:
        _client.ping()
        logger.info("Connected to Redis at %s:%s", host, port)
    except redis.ConnectionError:
        logger.error("Failed to connect to Redis at %s:%s", host, port)
        raise

    return _client


def publish_task(channel, task_data):
    r = get_client()
    payload = json.dumps(task_data, default=str)
    r.publish(channel, payload)
    logger.info("Published task to %s: %s", channel, task_data.get("task_id"))


def subscribe(channel):
    r = get_client()
    pubsub = r.pubsub()
    pubsub.subscribe(channel)
    return pubsub
