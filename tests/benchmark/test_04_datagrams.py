"""Benchmark for Datagram Performance."""

import asyncio
import contextlib
import gc
import logging
import ssl
from collections.abc import Generator, Iterator
from typing import Any, Final, cast

import pytest
from pytest_benchmark.fixture import BenchmarkFixture

from pywebtransport import ClientConfiguration, WebTransportClient, WebTransportSession

SERVER_URL_BASE: Final[str] = "https://127.0.0.1:4433"
WARMUP_ROUNDS: Final[int] = 5
BURST_COUNT: Final[int] = 30000
CONCURRENT_DATAGRAMS: Final[int] = 64
PAYLOAD_SIZE: Final[int] = 64
STATIC_VIEW: Final[memoryview] = memoryview(b"x" * PAYLOAD_SIZE)

logging.basicConfig(level=logging.CRITICAL, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")


@pytest.fixture
def client_configuration() -> ClientConfiguration:
    return ClientConfiguration(verify_mode=ssl.CERT_NONE)


class TestDatagramPerformance:

    def test_datagram_send_rate(
        self, *, benchmark: BenchmarkFixture, client_configuration: ClientConfiguration
    ) -> None:
        url = f"{SERVER_URL_BASE}/discard"

        with self._synchronous_session(configuration=client_configuration, url=url) as (loop, session):

            async def datagram_worker(*, remaining: Iterator[int]) -> None:
                for _ in remaining:
                    assert await session.send_datagram(data=STATIC_VIEW) is True

            async def run_burst() -> None:
                remaining = iter(range(BURST_COUNT))
                tasks = [
                    asyncio.create_task(coro=datagram_worker(remaining=remaining)) for _ in range(CONCURRENT_DATAGRAMS)
                ]
                await asyncio.gather(*tasks)

            for _ in range(WARMUP_ROUNDS):
                loop.run_until_complete(future=run_burst())
            gc.collect()

            benchmark(function_to_benchmark=lambda: loop.run_until_complete(future=run_burst()))

        statistics = cast(dict[str, Any], benchmark.stats)
        mean_time = statistics["mean"]
        datagrams_per_second = BURST_COUNT / mean_time if mean_time > 0 else 0
        benchmark.extra_info["datagrams_per_second"] = datagrams_per_second

    @contextlib.contextmanager
    def _synchronous_session(
        self, *, configuration: ClientConfiguration, url: str
    ) -> Generator[tuple[asyncio.AbstractEventLoop, WebTransportSession], None, None]:
        with asyncio.Runner() as runner:
            loop = runner.get_loop()
            stack = contextlib.AsyncExitStack()

            try:
                client = loop.run_until_complete(
                    future=stack.enter_async_context(cm=WebTransportClient(configuration=configuration))
                )
                session = loop.run_until_complete(future=client.connect(url=url))
                loop.run_until_complete(future=stack.enter_async_context(cm=session))
                loop.run_until_complete(future=session.wait_ready())
                yield loop, session
            finally:
                loop.run_until_complete(future=stack.aclose())
