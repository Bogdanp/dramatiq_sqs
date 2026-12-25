from collections.abc import Generator
from typing import TYPE_CHECKING, cast

import boto3
import dramatiq
import pytest
from dramatiq import Actor, Worker
from dramatiq.middleware import AgeLimit, Callbacks, Pipelines, Retries, TimeLimit
from moto.server import ThreadedMotoServer

from dramatiq_sqs.broker import SQSBroker, SQSConsumer
from dramatiq_sqs.queueset import QueueSet
from dramatiq_sqs.sqs_queue import SQSQueue, SQSQueueAttributes

if TYPE_CHECKING:
    from mypy_boto3_sqs import SQSClient


@pytest.fixture(scope="session")
def moto_server() -> Generator[ThreadedMotoServer]:
    server = ThreadedMotoServer(port=0)
    server.start()

    yield server

    server.stop()


@pytest.fixture(scope="session")
def sqs_endpoint_url(moto_server: ThreadedMotoServer) -> str:
    host, port = moto_server.get_host_and_port()
    return f"http://{host}:{port}"


@pytest.fixture
def client(sqs_endpoint_url: str) -> "SQSClient":
    return boto3.client(
        "sqs",
        region_name="eu-central-1",
        endpoint_url=sqs_endpoint_url,
        aws_access_key_id="000000000000",
        aws_secret_access_key="000000000000",
    )


@pytest.fixture
def visibility_timeout_s() -> int:
    return 2


@pytest.fixture
def namespace() -> str:
    return "pytest"


@pytest.fixture
def tags() -> dict[str, str]:
    return {"owner": "pytest"}


@pytest.fixture
def dl_queues_enabled() -> bool:
    return True


@pytest.fixture
def queue_attributes() -> SQSQueueAttributes | None:
    return None


@pytest.fixture
def dl_queue_attributes() -> SQSQueueAttributes | None:
    return None


@pytest.fixture
def max_retries() -> int:
    return 3


@pytest.fixture
def broker(
    client: "SQSClient",
    namespace: str,
    visibility_timeout_s: int,
    dl_queues_enabled: bool,
    queue_attributes: SQSQueueAttributes,
    dl_queue_attributes: SQSQueueAttributes,
    tags: dict[str, str],
    max_retries: int,
) -> Generator[SQSBroker]:
    broker = SQSBroker(
        client,
        namespace=namespace,
        middleware=[
            AgeLimit(),
            TimeLimit(),
            Callbacks(),
            Pipelines(),
            Retries(min_backoff=1, max_backoff=10, max_retries=max_retries),
        ],
        visibility_timeout_s=visibility_timeout_s,
        dl_queues_enabled=dl_queues_enabled,
        queue_attributes=queue_attributes,
        dl_queue_attributes=dl_queue_attributes,
        tags=tags,
    )

    dramatiq.set_broker(broker)

    yield broker

    for queueset in broker.queuesets.values():
        broker.client.delete_queue(QueueUrl=queueset.queue.url)

        if queueset.dl_queue is not None:
            broker.client.delete_queue(QueueUrl=queueset.dl_queue.url)


@pytest.fixture
def queue_name() -> str:
    return "default"


@pytest.fixture
def queueset(broker: SQSBroker, queue_name: str) -> QueueSet[SQSQueue]:
    broker.declare_queue(queue_name)
    return broker.queuesets[queue_name]


@pytest.fixture
def queue(queueset: QueueSet[SQSQueue]) -> SQSQueue:
    return queueset.queue


@pytest.fixture
def dl_queue(queueset: QueueSet[SQSQueue]) -> SQSQueue:
    assert queueset.dl_queue is not None
    return queueset.dl_queue


@pytest.fixture(autouse=True)
def _max_wait_time_seconds(monkeypatch: pytest.MonkeyPatch) -> None:
    from dramatiq_sqs import broker

    monkeypatch.setattr(broker, "MAX_WAIT_TIME_SECONDS", 0)


@pytest.fixture
def prefetch() -> int:
    return 1


@pytest.fixture
def consumer_timeout_ms() -> int:
    return 10


@pytest.fixture
def consumer(
    broker: SQSBroker,
    queue: SQSQueue,
    queue_name: str,
    prefetch: int,
    consumer_timeout_ms: int,
) -> Generator[SQSConsumer]:
    consumer = broker.consume(
        queue_name, prefetch=prefetch, timeout=consumer_timeout_ms
    )
    consumer = cast(SQSConsumer, consumer)
    yield consumer
    consumer.close()


@pytest.fixture
def actor_exception() -> Exception | None:
    return None


@pytest.fixture
def actor(
    broker: SQSBroker, queue_name: str, actor_exception: Exception | None
) -> Actor:
    @dramatiq.actor(broker=broker, queue_name=queue_name)
    def act() -> None:
        if actor_exception is not None:
            raise actor_exception

    return act


@pytest.fixture
def worker(broker: SQSBroker) -> Generator[Worker]:
    worker = dramatiq.Worker(broker, worker_timeout=10, worker_threads=2)
    worker.start()
    yield worker
    worker.stop()
