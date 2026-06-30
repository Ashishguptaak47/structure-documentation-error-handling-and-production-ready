import concurrent.futures
import fnmatch
import logging
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List

# Configure structured Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(threadName)s) %(message)s",
    datefmt="%H:%M:%S"
)
logger = logging.getLogger("EventBroker")

@dataclass
class Message:
    topic: str
    payload: Any
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    errors: List[str] = field(default_factory=list)

@dataclass
class Subscriber:
    id: str
    pattern: str
    callback: Callable[[Message], None]
    max_retries: int = 3
    backoff_factor: float = 0.05

class EventBroker:
    """
    Thread-safe, asynchronous event broker supporting wildcard subscription routing,
    automatic retries with exponential backoff, and dead-lettering of failed messages.
    """
    def __init__(self, max_workers: int = 4):
        self._lock = threading.RLock()
        self._subscribers: Dict[str, List[Subscriber]] = {}
        self._executor = concurrent.futures.ThreadPoolExecutor(
            max_workers=max_workers, 
            thread_name_prefix="BrokerWorker"
        )
        self.dlq: List[Message] = []

    def subscribe(self, subscriber: Subscriber) -> None:
        with self._lock:
            if subscriber.pattern not in self._subscribers:
                self._subscribers[subscriber.pattern] = []
            self._subscribers[subscriber.pattern].append(subscriber)
            logger.info(f"Subscriber '{subscriber.id}' listening to pattern '{subscriber.pattern}'")

    def unsubscribe(self, subscriber_id: str) -> None:
        with self._lock:
            removed = False
            for pattern, subs in list(self._subscribers.items()):
                updated = [s for s in subs if s.id != subscriber_id]
                if len(updated) != len(subs):
                    self._subscribers[pattern] = updated
                    removed = True
                if not self._subscribers[pattern]:
                    del self._subscribers[pattern]
            if removed:
                logger.info(f"Unsubscribed '{subscriber_id}' completely")

    def publish(self, topic: str, payload: Any) -> Message:
        message = Message(topic=topic, payload=payload)
        logger.info(f"Received publication on topic '{topic}' [ID: {message.id[:8]}]")
        
        matched_subs = []
        with self._lock:
            for pattern, subs in self._subscribers.items():
                if fnmatch.fnmatch(topic, pattern):
                    matched_subs.extend(subs)

        for sub in matched_subs:
            self._executor.submit(self._deliver_with_retry, sub, message)
            
        return message

    def _deliver_with_retry(self, sub: Subscriber, message: Message) -> None:
        attempt = 0
        while attempt <= sub.max_retries:
            try:
                sub.callback(message)
                logger.info(f"Successfully delivered message {message.id[:8]} to subscriber '{sub.id}'")
                return
            except Exception as e:
                attempt += 1
                err_msg = f"Subscriber '{sub.id}' failed attempt {attempt}/{sub.max_retries + 1}: {e}"
                logger.warning(err_msg)
                if attempt <= sub.max_retries:
                    sleep_duration = sub.backoff_factor * (2 ** (attempt - 1))
                    time.sleep(sleep_duration)
                else:
                    with self._lock:
                        message.errors.append(f"{sub.id} error: {str(e)}")

        # Delivery exhausted, redirect to DLQ
        self._route_to_dlq(message, sub.id)

    def _route_to_dlq(self, message: Message, subscriber_id: str) -> None:
        with self._lock:
            logger.error(f"Message {message.id[:8]} routed to DLQ from sub '{subscriber_id}'")
            if message not in self.dlq:
                self.dlq.append(message)

    def shutdown(self) -> None:
        logger.info("Shutting down EventBroker executor gracefully...")
        self._executor.shutdown(wait=True)
        logger.info("EventBroker successfully halted.")


# --- Simulation/Interactive Block ---
if __name__ == "__main__":
    logger.info("Starting EventBroker simulation...")
    broker = EventBroker(max_workers=3)

    # 1. Successful Subscriber
    def notify_user(msg: Message):
        logger.info(f"[Email Service] Sending notification: Order {msg.payload.get('id')} created!")

    # 2. Flaky/Failing Subscriber demonstrating retry mechanism & DLQ
    failure_counter = 0
    def charge_card(msg: Message):
        global failure_counter
        failure_counter += 1
        if failure_counter <= 2:
            raise ValueError("Gateway Timeout connection pool busy.")
        elif msg.payload.get("amount", 0) > 1000:
            raise PermissionError("Insufficient Funds.")
        logger.info(f"[Billing Service] Charged card ${msg.payload.get('amount')} successfully.")

    sub_email = Subscriber(id="email-service", pattern="orders.*", callback=notify_user)
    sub_billing = Subscriber(id="billing-service", pattern="orders.created", callback=charge_card, max_retries=2, backoff_factor=0.1)

    broker.subscribe(sub_email)
    broker.subscribe(sub_billing)

    # Trigger standard flow (Billing fails twice then succeeds on third try)
    logger.info("--- Publishing standard order ---")
    broker.publish("orders.created", {"id": "order-101", "amount": 250})

    # Give time to demonstrate retries and processing
    time.sleep(1.0)

    # Trigger DLQ flow (Billing fails continuously due to payment threshold violation)
    logger.info("--- Publishing high-value order ---")
    broker.publish("orders.created", {"id": "order-999", "amount": 5000})

    time.sleep(1.0)

    logger.info("Checking DLQ stats...")
    logger.info(f"DLQ Count: {len(broker.dlq)}")
    for item in broker.dlq:
        logger.info(f"DLQ Item ID: {item.id[:8]} | Topic: {item.topic} | Payload: {item.payload} | Errors: {item.errors}")

    broker.shutdown()
