import time
import pytest
from main import EventBroker, Subscriber, Message

def test_subscriber_wildcard_matching():
    broker = EventBroker(max_workers=2)
    received_messages = []

    def handler(msg: Message):
        received_messages.append(msg)

    sub = Subscriber(id="test-wildcard", pattern="finance.transactions.*", callback=handler)
    broker.subscribe(sub)

    broker.publish("finance.transactions.credit", {"val": 10})
    broker.publish("finance.transactions.debit", {"val": 5})
    broker.publish("finance.other.topic", {"val": 99})  # Should NOT match

    # Let async execution catch up
    time.sleep(0.1)

    assert len(received_messages) == 2
    assert received_messages[0].payload["val"] == 10
    assert received_messages[1].payload["val"] == 5

    broker.shutdown()

def test_retry_and_dlq_on_total_failure():
    broker = EventBroker(max_workers=2)
    failures = 0

    def failing_handler(msg: Message):
        nonlocal failures
        failures += 1
        raise RuntimeError("Permanent Database Failure")

    sub = Subscriber(id="failing-sub", pattern="error.trigger", callback=failing_handler, max_retries=2, backoff_factor=0.01)
    broker.subscribe(sub)
    broker.publish("error.trigger", "payload")

    time.sleep(0.2)

    assert failures == 3  # Try once + 2 retries
    assert len(broker.dlq) == 1
    assert "failing-sub error: Permanent Database Failure" in broker.dlq[0].errors[0]

    broker.shutdown()

def test_unsubscribing():
    broker = EventBroker(max_workers=1)
    received_count = 0

    def handler(msg: Message):
        nonlocal received_count
        received_count += 1

    sub = Subscriber(id="sub-to-remove", pattern="topic.test", callback=handler)
    broker.subscribe(sub)
    broker.publish("topic.test", "msg1")
    
    time.sleep(0.05)
    assert received_count == 1

    broker.unsubscribe("sub-to-remove")
    broker.publish("topic.test", "msg2")

    time.sleep(0.05)
    assert received_count == 1  # Should not increase

    broker.shutdown()
