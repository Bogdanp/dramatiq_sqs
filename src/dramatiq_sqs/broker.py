import binascii
import logging
import threading
import time
from base64 import b64decode, b64encode
from collections import deque
from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING, Any, NamedTuple

import boto3
import dramatiq
from dramatiq.common import compute_backoff
from dramatiq.errors import QueueJoinTimeout
from dramatiq.logging import get_logger

from dramatiq_sqs import utils
from dramatiq_sqs._types import Broker, Consumer
from dramatiq_sqs.exceptions import MessageDelayTooLong, MessageTooLarge
from dramatiq_sqs.queueset import QueueSet, QueueSetFactory, QueueSetRegistry
from dramatiq_sqs.sqs_queue import (
    SQSQueue,
    SQSQueueAttributes,
    Tags,
    ensure_sqs_queue,
    get_sqs_queue,
)

if TYPE_CHECKING:
    from mypy_boto3_sqs import SQSClient

# SQS quotas:
# https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html

#: The maximum number of seconds SQS will wait for the message to be acked before
#: redelivering it.
MAX_VISIBILITY_TIMEOUT_SECONDS = 12 * 3600

#: The maximum number of seconds a message can be delayed for.
MAX_DELAY_SECONDS = 15 * 60

#: The max number of messages that may be received at a time.
MAX_MESSAGES_PER_RECEIVE = 10

MAX_ENTRIES_PER_CHANGE_VISIBILITY_REQUEST = 10

#: The max value for WaitTimeSeconds.
#: https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-short-and-long-polling.html#sqs-long-polling
MAX_WAIT_TIME_SECONDS = 20


def SQSQueueSetFactory(
    sqs: "SQSClient",
    namespace: str | None = None,
    *,
    manage_queues: bool = False,
    queue_attributes: SQSQueueAttributes | None = None,
    dl_queues_enabled: bool = True,
    dl_queue_attributes: SQSQueueAttributes | None = None,
    tags: Tags | None = None,
) -> QueueSetFactory[SQSQueue]:
    def q_name(*parts: str) -> str:
        return "_".join(filter(None, (namespace, *parts)))

    def get_queue(name: str, attributes: SQSQueueAttributes | None) -> SQSQueue:
        if manage_queues:
            return ensure_sqs_queue(sqs, name, attributes, tags)

        return get_sqs_queue(sqs, name)

    def factory(name: str) -> QueueSet[SQSQueue]:
        queue = get_queue(q_name(name), queue_attributes)
        if dl_queues_enabled:
            dl_queue = get_queue(q_name(name, "dlq"), dl_queue_attributes)
        else:
            dl_queue = None

        return QueueSet(name, queue, dl_queue)

    return factory


class SQSBroker(Broker):
    """A Dramatiq_ broker that can be used with `Amazon SQS`_

    This backend has a number of limitations compared to the built-in
    Redis and RMQ backends:

      * the max amount of time messages can be delayed by is 15 minutes,
      * messages can be at most 1MiB large and
      * messages must be processed within 12 hours of being pulled,
      otherwise they will be redelivered.

    The backend uses boto3_ under the hood.  For details on how
    authorization works, check out its docs_.

    Parameters:
      client: An optional `boto3.Client` for SQS. If not provided, an instance will be
        created with default boto3 configuration.
      namespace: The prefix to use when creating queues.
      middleware: The set of middleware that apply to this broker.
      visibility_timeout_s: Initial VisibilityTimeout to use when fetching messages. The
        total visibility window will be periodically extended by this value while the
        message is in flight. Defaults to the queue's default. Note that this does not set
        the queue default, see `queue_attributes` if that is desired.
      dl_queues_enabled: Whether to designate matching dead letter queues for
        unrecoverably failed messages. Defaults to True.
      manage_queues: If True, SQS queues will be created as needed and their attributes
        adjusted to match the desired state.
      queue_attributes: Attributes to configure on the SQS queues. Only applies if
        `manage_queues`.
      dl_queue_attributes: Attributes to configure on the dead-letter SQS queues, if
        enabled. Only applies if `manage_queues`.
      tags: Tags to set on the SQS queues. Only applies if `manage_queues`.

    .. _Dramatiq: https://dramatiq.io
    .. _Amazon SQS: https://aws.amazon.com/sqs/
    .. _boto3: http://boto3.readthedocs.io/en/latest/index.html
    .. _docs: http://boto3.readthedocs.io/en/latest/guide/configuration.html
    """

    def __init__(
        self,
        client: "SQSClient | None" = None,
        *,
        namespace: str | None = None,
        middleware: list[dramatiq.Middleware] | None = None,
        visibility_timeout_s: int | None = None,
        dl_queues_enabled: bool = True,
        manage_queues: bool = True,
        queue_attributes: SQSQueueAttributes | None = None,
        dl_queue_attributes: SQSQueueAttributes | None = None,
        tags: dict[str, str] | None = None,
    ) -> None:
        self.client = client or boto3.client("sqs")
        self.queuesets = QueueSetRegistry[SQSQueue](
            factory=SQSQueueSetFactory(
                self.client,
                namespace,
                manage_queues=manage_queues,
                queue_attributes=queue_attributes,
                dl_queues_enabled=dl_queues_enabled,
                dl_queue_attributes=dl_queue_attributes,
                tags=tags,
            )
        )

        if (
            visibility_timeout_s is not None
            and not 1 <= visibility_timeout_s <= MAX_VISIBILITY_TIMEOUT_SECONDS
        ):
            raise ValueError(
                f"The visibility timeout of {visibility_timeout_s} is outside "
                f"of the valid range [1, {MAX_VISIBILITY_TIMEOUT_SECONDS}]."
            )

        self.visibility_timeout_s = visibility_timeout_s

        super().__init__(middleware=middleware)

    @property
    def consumer_class(self) -> type["SQSConsumer"]:
        return SQSConsumer

    def consume(
        self, queue_name: str, prefetch: int = 1, timeout: int = 30000
    ) -> Consumer[Any]:
        return SQSConsumer(
            self.client,
            self.queuesets[queue_name].queue,
            self.queuesets[queue_name].dl_queue,
            prefetch_limit=prefetch,
            idle_timeout_ms=timeout,
            visibility_timeout_s=self.visibility_timeout_s,
        )

    def declare_queue(self, queue_name: str) -> None:
        if queue_name not in self.queuesets:
            self.emit_before("declare_queue", queue_name)
            self.queuesets.declare_queueset(queue_name)
            self.emit_after("declare_queue", queue_name)

    def enqueue(
        self, message: dramatiq.Message, *, delay: int | None = None
    ) -> dramatiq.Message:
        queueset = self.queuesets[message.queue_name]
        queue = queueset.queue
        delay_seconds = (delay or 0) // 1000

        if delay_seconds > MAX_DELAY_SECONDS:
            raise MessageDelayTooLong(
                f"Messages in SQS cannot be delayed for longer than {MAX_DELAY_SECONDS} seconds."
            )

        self.emit_before("enqueue", message, delay)
        encoded_message = b64encode(message.encode()).decode()
        if len(encoded_message) > queue.max_message_size_bytes:
            raise MessageTooLarge(
                "Message size is over the queue's size limit: "
                f"{len(encoded_message)} > {queue.max_message_size_bytes}"
            )

        self.logger.debug(
            "Enqueueing message %r on queue %r.", message.message_id, queue.name
        )
        self.client.send_message(
            QueueUrl=queue.url,
            MessageBody=encoded_message,
            DelaySeconds=delay_seconds,
        )
        self.emit_after("enqueue", message, delay)
        return message

    def get_declared_queues(self) -> set[str]:
        return self.queuesets.declared_queuesets

    def get_declared_delay_queues(self) -> set[str]:
        return set()

    def flush(self, queue_name: str) -> None:
        queue = self.queuesets[queue_name].queue
        self.client.purge_queue(QueueUrl=queue.url)

    def flush_all(self) -> None:
        for queue_name in self.get_declared_queues():
            self.flush(queue_name)

    def get_total_message_count(self, queue_name: str) -> int:
        queue = self.queuesets[queue_name].queue
        attributes = self.client.get_queue_attributes(
            QueueUrl=queue.url,
            AttributeNames=[
                "ApproximateNumberOfMessages",
                "ApproximateNumberOfMessagesDelayed",
                "ApproximateNumberOfMessagesNotVisible",
            ],
        )["Attributes"]

        return sum(map(int, attributes.values()))

    def join(self, queue_name: str, *, timeout: int | None = None) -> None:
        # At least in some mock server implementations, a message changing state is not
        # reflected in the queue attributes atomically; e.g. when a single message in a
        # queue goes from delayed to visible, both ApproximateNumberOfMessagesDelayed
        # and ApproximateNumberOfMessages may be 0 for a brief moment. To avoid
        # returning too early, wait for the count to stabilize after a scientifically
        # chosen number of checks.
        counts = deque([float("inf")], maxlen=3)
        deadline = time.monotonic() + timeout if timeout is not None else float("inf")

        while time.monotonic() < deadline:
            counts.append(self.get_total_message_count(queue_name))

            if sum(counts) == 0:
                return

            time.sleep(0.02)

        raise QueueJoinTimeout(queue_name)

    def join_all(self) -> None:
        for queue_name in self.get_declared_queues():
            self.join(queue_name)


class _SQSMessage(dramatiq.MessageProxy):
    def __init__(
        self,
        message: dramatiq.Message,
        *,
        receipt_handle: str,
        raw_body: str | None = None,
    ) -> None:
        super().__init__(message)

        self.receipt_handle = receipt_handle
        self.raw_body = raw_body


class _Lease(NamedTuple):
    deadline: float
    max_deadline: float


class SQSConsumer(Consumer[_SQSMessage]):
    def __init__(
        self,
        client: "SQSClient",
        queue: SQSQueue,
        dl_queue: SQSQueue | None,
        prefetch_limit: int,
        idle_timeout_ms: int,
        *,
        visibility_timeout_s: int | None = None,
    ) -> None:
        self.logger: logging.Logger = get_logger(__name__, type(self))
        self.client = client
        self.queue = queue
        self.dl_queue = dl_queue

        self.visibility_timeout_s = (
            visibility_timeout_s or self.queue.visibility_timeout_s
        )

        self.idle_timeout_ms = idle_timeout_ms

        self.prefetch_limit = prefetch_limit
        self.prefetch_buffer: deque = deque()
        self.prefetch_backoffs = 0
        self.leases: dict[str, _Lease] = {}
        self._leases_lock = threading.Lock()

        self._heartbeat = threading.Thread(
            target=self._run_heartbeat,
            name=f"SQSHeartbeat[{self.queue.name}]",
            args=[self.visibility_timeout_s / 2],
            daemon=True,
        )
        self._heartbeat_started = False
        self._heartbeat_stopped = threading.Event()

    def ack(self, message: "_SQSMessage") -> None:
        with self._leases_lock:
            self.leases.pop(message.receipt_handle, None)

        self.client.delete_message(
            QueueUrl=self.queue.url, ReceiptHandle=message.receipt_handle
        )

    def nack(self, message: _SQSMessage) -> None:
        if self.dl_queue is not None and message.raw_body is not None:
            self.client.send_message(
                QueueUrl=self.dl_queue.url, MessageBody=message.raw_body
            )

        self.ack(message)

    def _change_visibility_batch(
        self, requests: Sequence[tuple[str, int]]
    ) -> tuple[list[str], list[str]]:
        response = self.client.change_message_visibility_batch(
            QueueUrl=self.queue.url,
            Entries=[
                {
                    "Id": str(i),
                    "ReceiptHandle": receipt,
                    "VisibilityTimeout": timeout_s,
                }
                for i, (receipt, timeout_s) in enumerate(requests)
            ],
        )
        successful = [requests[int(s["Id"])][0] for s in response.get("Successful", [])]

        failed = []
        for fail in response.get("Failed", []):
            code, message = fail.get("Code"), fail.get("Message")

            if code in {"MessageNotInflight", "ReceiptHandleIsInvalid"}:
                level = logging.WARNING
            else:
                level = logging.ERROR

            self.logger.log(
                level, "Failed to change message visibility: %s: %s", code, message
            )
            failed.append(requests[int(fail["Id"])][0])

        return successful, failed

    def requeue(self, messages: Iterable[_SQSMessage]) -> None:
        """Terminate the VisibilityTimeout to make the messages immediately visible
        again.
        """
        requests = set()

        with self._leases_lock:
            for message in messages:
                self.leases.pop(message.receipt_handle, None)
                requests.add((message.receipt_handle, 0))

        for batch in utils.batched(requests, MAX_ENTRIES_PER_CHANGE_VISIBILITY_REQUEST):
            self._change_visibility_batch(batch)

    def close(self) -> None:
        # Stop the heartbeat thread
        self._heartbeat_stopped.set()
        if self._heartbeat.is_alive():
            self._heartbeat.join()

        # Drain the prefetch buffer: messages fetched from SQS but never
        # returned via ``__next__`` are invisible until ``VisibilityTimeout``
        # expires. ``Worker.stop`` drains ``work_queue`` and ``delay_queue``
        # but has no awareness of this internal buffer, so ``close`` is the
        # last hook to put them back.
        self.requeue(self.prefetch_buffer)
        self.prefetch_buffer = deque()

    def _fetch_messages(
        self, max_number: int = MAX_MESSAGES_PER_RECEIVE
    ) -> deque[_SQSMessage]:
        messages = deque()
        wait_time_s = MAX_WAIT_TIME_SECONDS
        timeout_s = self.visibility_timeout_s

        while max_number > 0:
            sqs_messages = self.client.receive_message(
                QueueUrl=self.queue.url,
                MaxNumberOfMessages=min(max_number, MAX_MESSAGES_PER_RECEIVE),
                VisibilityTimeout=timeout_s,
                WaitTimeSeconds=wait_time_s,
            ).get("Messages", [])

            receive_time = time.monotonic() - 0.25
            lease = _Lease(
                deadline=receive_time + timeout_s,
                max_deadline=receive_time + MAX_VISIBILITY_TIMEOUT_SECONDS,
            )

            for sqs_message in sqs_messages:
                raw_body = sqs_message["Body"]
                receipt_handle = sqs_message["ReceiptHandle"]

                try:
                    message = dramatiq.Message.decode(b64decode(raw_body))
                except (binascii.Error, dramatiq.DecodeError):
                    self.logger.exception("Failed to decode message: %r", raw_body)
                    continue

                with self._leases_lock:
                    self.leases[receipt_handle] = lease

                message_proxy = _SQSMessage(
                    message,
                    receipt_handle=receipt_handle,
                    # Memory optimization - only keep the raw body for the purpose
                    # of sending it to the DLQ, iff it is enabled.
                    raw_body=raw_body if self.dl_queue is not None else None,
                )
                messages.append(message_proxy)

            max_number -= len(sqs_messages)

            if len(sqs_messages) < MAX_MESSAGES_PER_RECEIVE:
                break

            wait_time_s = 0

        return messages

    def _extend_leases(self, interval_s: float) -> None:
        while True:
            now = time.monotonic()
            requests = []

            with self._leases_lock:
                for receipt_handle, lease in self.leases.items():
                    if lease.deadline > now + interval_s * 1.1:
                        # The deadline is far enough in the future that extending it can
                        # be left to a subsequent iteration.
                        continue

                    if lease.deadline > lease.max_deadline - 1.0:
                        # The deadline is so close to the max that extending it would
                        # not make sense.
                        continue

                    max_timeout_s = int(lease.max_deadline - now)
                    if max_timeout_s < 1:
                        # The max deadline is so close (or is in the past) that it would
                        # result in an invalid extension by zero or negative seconds.
                        continue

                    visibility_timeout_s = min(self.visibility_timeout_s, max_timeout_s)
                    requests.append((receipt_handle, visibility_timeout_s))

                    if len(requests) == MAX_ENTRIES_PER_CHANGE_VISIBILITY_REQUEST:
                        break

            if not requests:
                break

            extend_time = time.monotonic()
            _successful, failed = self._change_visibility_batch(requests)

            with self._leases_lock:
                for receipt_handle, timeout_s in requests:
                    if receipt_handle not in self.leases:
                        # - We may have failed to heartbeat a message because it
                        # had been acked/nacked/requeued shortly before the call.
                        # - If the heartbeat succeeded, ack/nack/requeue may still have
                        # invalidated the receipt shortly after.
                        continue

                    if receipt_handle in failed:
                        # Unexpected failure (due to network stalling, clock skew etc.)
                        # may still have happened without receipt invalidation. We can't
                        # do anything about this so just throw it away.
                        self.leases.pop(receipt_handle)
                        continue

                    # pop + reinsert is intentional to keep the leases ordered by their
                    # extension priority - "oldest" first, though not strictly.
                    lease = self.leases.pop(receipt_handle)
                    new_lease = _Lease(extend_time + timeout_s, lease.max_deadline)
                    self.leases[receipt_handle] = new_lease

    def _run_heartbeat(self, interval_s: float) -> None:
        while not self._heartbeat_stopped.wait(interval_s):
            try:
                self._extend_leases(interval_s)
            except Exception:
                self.logger.critical(
                    "Unexpected error in the heartbeat thread", exc_info=True
                )

    def _start_heartbeat(self) -> None:
        if not self._heartbeat_started:
            self._heartbeat.start()
            self._heartbeat_started = True

    @property
    def prefetch_total(self) -> int:
        return len(self.leases)

    def __next__(self) -> _SQSMessage | None:
        """Return a single message from the prefetch buffer. If the buffer is empty,
        first try to fill it once, up to ``prefetch_limit``.
        """
        self._start_heartbeat()

        if not self.prefetch_buffer:
            # Dramatiq's logic is to include in-progress messages in ``prefetch_limit``,
            # so we may still have an empty buffer but enough in-progress messages -
            # in this case we stall for up to ``idle_timeout_ms`` to not waste CPU.

            free_capacity = self.prefetch_limit - self.prefetch_total
            if free_capacity <= 0:
                self.prefetch_backoffs, backoff_ms = compute_backoff(
                    self.prefetch_backoffs, max_backoff=self.idle_timeout_ms
                )
                time.sleep(backoff_ms / 1000)
                return None

            self.prefetch_buffer = self._fetch_messages(free_capacity)
            self.prefetch_backoffs = 0

        try:
            return self.prefetch_buffer.popleft()
        except IndexError:
            return None
