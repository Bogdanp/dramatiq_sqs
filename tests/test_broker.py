import time
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from typing import TYPE_CHECKING, Any, cast

import dramatiq
import pytest
from dramatiq import Worker

from dramatiq_sqs.broker import MAX_MESSAGES_PER_RECEIVE, SQSBroker, SQSConsumer
from dramatiq_sqs.exceptions import MessageDelayTooLong, MessageTooLarge
from dramatiq_sqs.sqs_queue import SQSQueue, SQSQueueAttributes

if TYPE_CHECKING:
    from mypy_boto3_sqs import SQSClient


def test_can_enqueue_and_process_messages(
    broker: SQSBroker, worker: Worker, queue_name: str
) -> None:
    # Given that I have an actor that stores incoming messages in a database
    db = []

    @dramatiq.actor
    def do_work(x: int) -> None:
        db.append(x)

    # When I send that actor a message
    do_work.send(1)

    # And wait for it to be processed
    broker.join(queue_name)

    # Then the db should contain that message
    assert db == [1]


def test_failed_messages_are_deleted_from_queue(
    broker: SQSBroker, worker: Worker, queue_name: str
) -> None:
    @dramatiq.actor(max_retries=0)
    def do_work() -> None:
        raise RuntimeError()

    do_work.send()

    broker.join(queue_name)


@pytest.mark.parametrize(("max_retries", "attempts"), [(0, 5), (3, 5)])
def test_failed_messages_are_sent_to_dlq(
    broker: SQSBroker,
    worker: Worker,
    queue_name: str,
    dl_queue: SQSQueue,
    max_retries: int,
    attempts: int,
) -> None:
    @dramatiq.actor(max_retries=max_retries)
    def do_work() -> None:
        raise RuntimeError()

    for _ in range(attempts):
        do_work.send()

    broker.join(queue_name)

    assert dl_queue is not None

    messages = broker.client.receive_message(
        QueueUrl=dl_queue.url, MaxNumberOfMessages=10
    ).get("Messages", [])

    assert len(messages) == attempts


@pytest.mark.parametrize(
    ("prefetch", "already_prefetched"),
    [
        (1, 0),
        (2, 1),
        (MAX_MESSAGES_PER_RECEIVE, 0),
        (MAX_MESSAGES_PER_RECEIVE + 1, 0),
        (MAX_MESSAGES_PER_RECEIVE + 1, 3),
    ],
)
def test_prefetches_on_next(
    broker: SQSBroker, queue_name: str, prefetch: int, already_prefetched: int
) -> None:
    @dramatiq.actor
    def do_work() -> None:
        pass

    for _ in range(2 * prefetch):
        do_work.send()

    consumer = broker.consume(queue_name, prefetch=prefetch, timeout=10)
    consumer = cast(SQSConsumer, consumer)
    consumer.prefetch_total = already_prefetched

    assert next(consumer) is not None
    assert consumer.prefetch_total == prefetch
    assert len(consumer.prefetch_buffer) == prefetch - already_prefetched - 1


@pytest.mark.parametrize("prefetch", [1, 2, MAX_MESSAGES_PER_RECEIVE])
def test_does_not_prefetch_if_at_limit(
    broker: SQSBroker, queue_name: str, prefetch: int
) -> None:
    @dramatiq.actor
    def do_work() -> None:
        pass

    for _ in range(2 * prefetch):
        do_work.send()

    consumer = broker.consume(queue_name, prefetch=prefetch, timeout=10)
    consumer = cast(SQSConsumer, consumer)
    consumer.prefetch_total = prefetch

    assert next(consumer) is None
    assert consumer.prefetch_total == prefetch
    assert len(consumer.prefetch_buffer) == 0


def test_consumer_backs_off_when_prefetch_limit_reached(
    broker: SQSBroker, queue_name: str
) -> None:
    # Given an actor and a consumer with prefetch=1
    @dramatiq.actor()
    def do_work() -> None:
        pass

    consumer_timeout_ms = 1000
    consumer = broker.consume(queue_name, prefetch=1, timeout=consumer_timeout_ms)

    # When I send a message and consume it, reaching the prefetch limit
    do_work.send()
    next(consumer)

    # And then continue to call __next__ while at the limit
    deadline = time.monotonic() + consumer_timeout_ms / 1000
    calls = 0
    while time.monotonic() < deadline:
        assert next(consumer) is None
        calls += 1

    # Then the consumer must have backed off so the number of __next__ calls stays small
    # instead of spinning.
    assert calls < consumer_timeout_ms / 50


def test_close_requeues_prefetched_messages(broker: SQSBroker, queue_name: str) -> None:
    # Given that I have an actor and a handful of pending messages
    @dramatiq.actor
    def do_work() -> None:
        pass

    for _ in range(3):
        do_work.send()

    # When I start consuming with a prefetch large enough to pull them all
    # into the internal buffer at once
    consumer = broker.consume(queue_name, prefetch=5)
    consumer = cast(SQSConsumer, consumer)

    assert next(consumer) is not None

    # Then there should be buffered messages that haven't been returned yet
    buffered_count = len(consumer.prefetch_buffer)
    assert buffered_count >= 1

    # When I close the consumer
    consumer.close()

    # Then the internal buffer is drained
    assert len(consumer.prefetch_buffer) == 0

    # And a fresh consumer can read the buffered messages immediately —
    # meaning they were requeued, not left invisible until VisibilityTimeout.
    new_consumer = broker.consume(queue_name, prefetch=5)
    for _ in range(buffered_count):
        assert next(new_consumer) is not None


def test_can_enqueue_delayed_messages(
    broker: SQSBroker, worker: Worker, queue_name: str
) -> None:
    # Given that I have an actor that stores incoming messages in a database
    db = []

    @dramatiq.actor
    def do_work(x: int) -> None:
        db.append(x)

    # When I send that actor a delayed message
    start_time = time.time()
    do_work.send_with_options(args=(1,), delay=5000)

    broker.join(queue_name)

    # Then the db should contain that message
    assert db == [1]

    # And an appropriate amount of time should have passed
    delta = time.time() - start_time
    assert delta >= 5


def test_cant_delay_messages_for_longer_than_15_seconds(
    broker: SQSBroker, queue_name: str
) -> None:
    # Given that I have an actor
    @dramatiq.actor
    def do_work() -> None:
        pass

    # When I attempt to send that actor a message farther than 15 minutes into the future
    # Then I should get back a MessageDelayTooLong
    with pytest.raises(MessageDelayTooLong):
        do_work.send_with_options(delay=3600000)


def test_can_requeue_consumed_messages(broker: SQSBroker, queue_name: str) -> None:
    # Given that I have an actor
    @dramatiq.actor
    def do_work() -> None:
        pass

    # When I send that actor a message
    do_work.send()

    # And consume the message off the queue
    consumer = broker.consume(queue_name)
    first_message = next(consumer)
    assert first_message is not None

    # And requeue the message
    consumer.requeue([first_message])

    # Then I should be able to consume the message again immediately
    second_message = next(consumer)
    assert first_message == second_message


def test_options_set_in_before_enqueue_are_sent(
    broker: SQSBroker, queue_name: str
) -> None:
    # Given that I have a middleware that adds an option before enqueueing
    class StampMiddleware(dramatiq.Middleware):
        def before_enqueue(
            self, broker: dramatiq.Broker, message: dramatiq.Message, delay: int
        ) -> None:
            message.options["stamped"] = True

    broker.add_middleware(StampMiddleware())

    # And an actor
    @dramatiq.actor
    def do_work() -> None:
        pass

    # When I send that actor a message
    do_work.send()

    # Then the consumed message should contain that option
    message = next(broker.consume(queue_name))
    assert message is not None
    assert message.options.get("stamped") is True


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
    tags: dict[str, str],
    sqs: "SQSClient",
    ensure_queue_trigger: Callable[[str], Any],
) -> None:
    broker.declare_queue(queue_name)

    assert broker.get_declared_queues() == {queue_name}
    assert len(sqs.list_queues().get("QueueUrls", [])) == 0

    ensure_queue_trigger(queue_name)

    for sqs_queue_name in sqs_queue_names:
        queue_url = sqs.get_queue_url(
            QueueName=sqs_queue_name.format(namespace=namespace)
        )["QueueUrl"]

        assert sqs.list_queue_tags(QueueUrl=queue_url)["Tags"] == tags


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


def test_flush(broker: SQSBroker, queue_name: str) -> None:
    @dramatiq.actor()
    def do_work() -> None:
        pass

    for _ in range(42):
        do_work.send()

    assert broker.get_total_message_count(queue_name) == 42

    broker.flush(queue_name)

    assert broker.get_total_message_count(queue_name) == 0
