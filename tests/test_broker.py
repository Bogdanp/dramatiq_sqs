import time
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from typing import TYPE_CHECKING, Any, cast

import dramatiq
import pytest
from dramatiq import Actor, Worker

from dramatiq_sqs.broker import (
    MAX_DELAY_SECONDS,
    MAX_ENTRIES_PER_CHANGE_VISIBILITY_REQUEST,
    MAX_MESSAGES_PER_RECEIVE,
    SQSBroker,
    SQSConsumer,
)
from dramatiq_sqs.exceptions import MessageDelayTooLong, MessageTooLarge
from dramatiq_sqs.sqs_queue import SQSQueue, SQSQueueAttributes

if TYPE_CHECKING:
    from mypy_boto3_sqs import SQSClient


def test_can_enqueue_and_consume_messages(actor: Actor, consumer: SQSConsumer) -> None:
    # When I send a message
    actor.send()

    # Then the message can be consumed
    assert next(consumer) is not None


@pytest.mark.parametrize(
    ("size_delta", "context"),
    [
        (+10, pytest.raises(MessageTooLarge)),
        (+1, pytest.raises(MessageTooLarge)),
        (0, nullcontext()),
        (-1, nullcontext()),
        (-10, nullcontext()),
    ],
)
def test_enqueue_validates_message_size_against_queue(
    queue: SQSQueue,
    size_delta: int,
    context: AbstractContextManager,
) -> None:
    @dramatiq.actor()
    def do_work(x: str) -> None:
        pass

    # build a message with a maximum allowed size, base64-decoded
    max_size = 3 * queue.max_message_size_bytes // 4
    blank_size = len(do_work.message("").encode())
    padded_arg = "x" * (max_size - blank_size + size_delta)

    with context:
        do_work.send(padded_arg)


@pytest.mark.parametrize(
    ("prefetch", "inprogress"),
    [
        (1, 0),
        (2, 1),
        (MAX_MESSAGES_PER_RECEIVE, 0),
        (MAX_MESSAGES_PER_RECEIVE + 1, 0),
        (MAX_MESSAGES_PER_RECEIVE + 1, 3),
    ],
)
def test_consumer_prefetches_on_next(
    actor: Actor, consumer: SQSConsumer, prefetch: int, inprogress: int
) -> None:
    # Given a consumer with some messages sent off to the work queue
    for _ in range(inprogress):
        actor.send()
        next(consumer)

    assert next(consumer) is None
    assert len(consumer.prefetch_buffer) == 0

    # When I send more messages
    for _ in range(prefetch):
        actor.send()

    # Consuming a single message will also buffer others, up to the limit
    assert next(consumer) is not None
    assert consumer.prefetch_total == prefetch
    assert len(consumer.prefetch_buffer) == prefetch - inprogress - 1


@pytest.mark.parametrize("consumer_timeout_ms", [1000])
@pytest.mark.parametrize("prefetch", [1, 2, MAX_MESSAGES_PER_RECEIVE])
def test_consumer_does_not_prefetch_if_at_limit(
    actor: Actor, consumer: SQSConsumer, prefetch: int, consumer_timeout_ms: int
) -> None:
    # Given a consumer with a prefetch limit reached
    for _ in range(prefetch):
        actor.send()
        next(consumer)

    assert next(consumer) is None
    assert len(consumer.prefetch_buffer) == 0

    # When I send more messages
    for _ in range(prefetch):
        actor.send()

    # And continue to call __next__ while at the limit
    deadline = time.monotonic() + consumer_timeout_ms / 1000
    calls = 0
    while time.monotonic() < deadline:
        # Then attempting to consume them will have no effect
        assert next(consumer) is None
        assert consumer.prefetch_total == prefetch
        assert len(consumer.prefetch_buffer) == 0

        calls += 1

    # Then the consumer must have backed off so the number of __next__ calls stays small
    # instead of spinning.
    assert calls < consumer_timeout_ms / 50


@pytest.mark.parametrize(("max_retries", "attempts"), [(0, 5), (3, 5)])
@pytest.mark.parametrize("actor_exception", [RuntimeError])
def test_failed_messages_are_sent_to_dlq(
    actor: Actor, worker: Worker, dl_queue: SQSQueue, attempts: int, client: "SQSClient"
) -> None:
    # When I send a number of messages bound to fail
    for _ in range(attempts):
        actor.send()

    # And wait for them to be processed
    worker.join()

    # Then all the messages end up in the DLQ
    assert dl_queue is not None
    messages = client.receive_message(
        QueueUrl=dl_queue.url, MaxNumberOfMessages=10
    ).get("Messages", [])
    assert len(messages) == attempts


@pytest.mark.parametrize("prefetch", [5])
def test_close_requeues_prefetched_messages(
    actor: Actor, broker: SQSBroker, queue_name: str, prefetch: int
) -> None:
    # When I send a handful of messages
    for _ in range(prefetch - 1):
        actor.send()

    # And start consuming with a prefetch large enough to pull them all
    # into the internal buffer at once
    consumer = broker.consume(queue_name, prefetch=prefetch)
    consumer = cast(SQSConsumer, consumer)

    assert next(consumer) is not None

    # Then there should be buffered messages that haven't been returned yet
    buffered_count = len(consumer.prefetch_buffer)
    assert buffered_count >= 1

    # When I close the consumer
    consumer.close()

    # Then the internal buffer is drained
    assert len(consumer.prefetch_buffer) == 0

    # And a fresh consumer can read the buffered messages immediately -
    # meaning they were requeued, not left invisible until VisibilityTimeout.
    new_consumer = broker.consume(queue_name, prefetch=prefetch)
    for _ in range(buffered_count):
        assert next(new_consumer) is not None


def test_can_enqueue_delayed_messages(
    actor: Actor, consumer: SQSConsumer, queue_name: str
) -> None:
    # When I send a message with a noticeable delay
    delay_ms = 2000
    start_time = time.monotonic()
    actor.send_with_options(args=(1,), delay=delay_ms)

    # And wait until it's consumed
    while next(consumer) is None:
        pass

    # Then an appropriate amount of time should have passed
    assert time.monotonic() - start_time >= delay_ms / 1000


def test_cant_delay_messages_for_longer_than_max(actor: Actor) -> None:
    # When I attempt to send a message with a delay higher than supported
    # Then I should get back a MessageDelayTooLong
    with pytest.raises(MessageDelayTooLong):
        actor.send_with_options(delay=(MAX_DELAY_SECONDS + 1) * 1000)


def test_can_requeue_consumed_messages(actor: Actor, consumer: SQSConsumer) -> None:
    # When I send a message
    actor.send()

    # And consume the message off the queue
    first_message = next(consumer)
    assert first_message is not None

    # And requeue the same message
    consumer.requeue([first_message])

    # Then I should be able to consume the message again immediately
    second_message = next(consumer)
    assert first_message == second_message


def test_lease_tracked_and_untracked(actor: Actor, consumer: SQSConsumer) -> None:
    # When send a message
    actor.send()

    # And then consume it
    message = next(consumer)

    # Then the receipt handle is tracked as a lease
    assert message is not None
    assert message.receipt_handle in consumer.leases

    # When I ack or nack the message
    consumer.ack(message)

    # Then its lease is removed
    assert message.receipt_handle not in consumer.leases


def test_heartbeat_start_stop(consumer: SQSConsumer) -> None:
    # Give an initialized consumer
    # Then the heartbeat thread is not running yet
    assert not consumer._heartbeat.is_alive()

    # When I advance the consumer
    next(consumer)

    # Then the heartbeat thread is running
    assert consumer._heartbeat.is_alive()

    # When I close the consumer
    consumer.close()

    # Then the heartbeat thread stops
    assert not consumer._heartbeat.is_alive()


@pytest.mark.parametrize("prefetch", [1, MAX_ENTRIES_PER_CHANGE_VISIBILITY_REQUEST + 2])
def test_heartbeat_extends_visibility_timeout(
    prefetch: int,
    actor: Actor,
    consumer: SQSConsumer,
    visibility_timeout_s: int,
    queue: SQSQueue,
    client: "SQSClient",
) -> None:
    # When I send a number of messages
    for _ in range(prefetch):
        actor.send()

    # And consume all of them
    messages = []
    for _ in range(prefetch):
        message = next(consumer)
        assert message is not None
        messages.append(message)

    # And hold them for longer than the initial visibility timeout
    time.sleep(visibility_timeout_s + 1)

    # Then none of them are invisible on the queue in the meantime
    sqs_messages = client.receive_message(
        QueueUrl=queue.url, MaxNumberOfMessages=1, WaitTimeSeconds=0
    ).get("Messages", [])
    assert sqs_messages == []

    # And all the consumed messages can still be acked
    for message in messages:
        consumer.ack(message)
        assert message.receipt_handle not in consumer.leases


def test_options_set_in_before_enqueue_are_sent(
    broker: SQSBroker, actor: Actor, consumer: SQSConsumer
) -> None:
    # Given that I have a middleware that adds an option before enqueueing
    class StampMiddleware(dramatiq.Middleware):
        def before_enqueue(
            self, broker: dramatiq.Broker, message: dramatiq.Message, delay: int
        ) -> None:
            message.options["stamped"] = True

    broker.add_middleware(StampMiddleware())

    # When I send a message and consume it
    actor.send()
    message = next(consumer)

    # Then the consumed message should contain that option
    assert message is not None
    assert message.options.get("stamped") is True


def test_flush(broker: SQSBroker, actor: Actor, queue_name: str) -> None:
    for _ in range(7):
        actor.send()

    assert broker.get_total_message_count(queue_name) == 7

    broker.flush(queue_name)

    assert broker.get_total_message_count(queue_name) == 0


@pytest.fixture(params=["consume", "enqueue"])
def ensure_queue_trigger(
    request: pytest.FixtureRequest, broker: SQSBroker
) -> Callable[[str], Any]:
    match request.param:
        case "consume":
            return lambda queue_name: broker.consume(queue_name)
        case "enqueue":
            return lambda queue_name: broker.enqueue(
                dramatiq.Message(queue_name, "test", (), {}, {})
            )

    assert False, "invalid fixture param"


@pytest.mark.parametrize(
    ("queue_name", "dl_queues_enabled", "sqs_queue_names"),
    [
        ("queue42", False, ["{namespace}_queue42"]),
        ("queue42", True, ["{namespace}_queue42", "{namespace}_queue42_dlq"]),
    ],
)
def test_declare_queue(
    queue_name: str,
    sqs_queue_names: list[str],
    broker: SQSBroker,
    namespace: str,
    client: "SQSClient",
    ensure_queue_trigger: Callable[[str], Any],
) -> None:
    # When I declare a queue
    broker.declare_queue(queue_name)

    # Then no real queue resources are provisioned yet
    assert broker.get_declared_queues() == {queue_name}
    assert len(client.list_queues().get("QueueUrls", [])) == 0

    # When one of the actions requiring a real queue is triggered
    ensure_queue_trigger(queue_name)

    # Then the SQS queues should exist
    for sqs_queue_name in sqs_queue_names:
        client.get_queue_url(
            QueueName=sqs_queue_name.format(namespace=namespace),
        )["QueueUrl"]


@pytest.mark.parametrize(
    ("queue_attributes"),
    [
        {"MessageRetentionPeriod": str(24 * 3600), "VisibilityTimeout": str(42)},
        {"MaximumMessageSize": str(512 * 1024), "DelaySeconds": str(127)},
    ],
)
def test_queue_attributes_are_configurable(
    queue: SQSQueue, queue_attributes: SQSQueueAttributes
) -> None:
    assert queue.attributes.items() >= queue_attributes.items()


@pytest.mark.parametrize(
    ("dl_queue_attributes"),
    [
        {"MessageRetentionPeriod": str(48 * 3600), "VisibilityTimeout": str(42)},
        {"MaximumMessageSize": str(1024 * 1024), "DelaySeconds": str(255)},
    ],
)
def test_dead_letter_queue_attributes_are_configurable(
    dl_queue: SQSQueue | None, dl_queue_attributes: SQSQueueAttributes
) -> None:
    assert dl_queue is not None
    assert dl_queue.attributes.items() >= dl_queue_attributes.items()


@pytest.mark.parametrize(
    ("queue_attributes", "max_message_size_bytes"),
    [
        ({"MaximumMessageSize": str(1024 * 1024)}, 1024 * 1024),
        ({"MaximumMessageSize": str(256 * 1024)}, 256 * 1024),
        ({"MaximumMessageSize": str(128 * 1024)}, 128 * 1024),
    ],
)
def test_maximum_message_size_is_configurable(
    queue: SQSQueue, max_message_size_bytes: int
) -> None:
    assert queue.max_message_size_bytes == max_message_size_bytes


def test_maximum_message_size_is_inferred(queue: SQSQueue) -> None:
    # This expected value is hardcoded to moto's default, but the important thing is
    # that the attribute is read from the queue, without us having configured it.
    assert queue.max_message_size_bytes == 1024 * 1024
