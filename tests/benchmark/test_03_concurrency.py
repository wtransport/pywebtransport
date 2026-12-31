"""Benchmark for Concurrency and Multiplexing."""

import asyncio
import contextlib
import gc
import logging
import ssl
from collections.abc import Generator
from typing import Any, Final, cast

import pytest
from pytest_benchmark.fixture import BenchmarkFixture

from pywebtransport import ClientConfiguration, WebTransportClient, WebTransportSession

SERVER_URL_BASE: Final[str] = "https://127.0.0.1:4433"
WARMUP_ROUNDS: Final[int] = 5
MEASUREMENT_ROUNDS: Final[int] = 100
CONCURRENT_STREAMS: Final[int] = 20
CONCURRENT_CONNECTIONS: Final[int] = 50
PAYLOAD_SIZE: Final[int] = 65536
STATIC_VIEW: Final[memoryview] = memoryview(b"x" * PAYLOAD_SIZE)

logging.basicConfig(level=logging.CRITICAL, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")


@pytest.fixture
def client_configuration() -> ClientConfiguration:
    return ClientConfiguration(max_connections=4000, verify_mode=ssl.CERT_NONE)


class TestConcurrency:

    def test_multiplexing_rate(self, *, benchmark: BenchmarkFixture, client_configuration: ClientConfiguration) -> None:
        url = f"{SERVER_URL_BASE}/discard"

        with self._synchronous_session(configuration=client_configuration, url=url) as (loop, session):

            async def stream_worker() -> None:
                stream = await session.create_bidirectional_stream()
                await stream.write(data=STATIC_VIEW, end_stream=True)
                await stream.read_all()

            async def run_multiplexing() -> None:
                tasks = [asyncio.create_task(coro=stream_worker()) for _ in range(CONCURRENT_STREAMS)]
                await asyncio.gather(*tasks)

            for _ in range(WARMUP_ROUNDS):
                loop.run_until_complete(future=run_multiplexing())
            gc.collect()

            benchmark(function_to_benchmark=lambda: loop.run_until_complete(future=run_multiplexing()))

        statistics = cast(dict[str, Any], benchmark.stats)
        mean_time = statistics["mean"]

        streams_per_second = CONCURRENT_STREAMS / mean_time if mean_time > 0 else 0
        benchmark.extra_info["streams_per_second"] = streams_per_second

    def test_connection_rate(self, *, benchmark: BenchmarkFixture, client_configuration: ClientConfiguration) -> None:
        url = f"{SERVER_URL_BASE}/latency"

        with self._synchronous_client(configuration=client_configuration) as (loop, client):
            sessions: list[WebTransportSession] = []

            async def connect_worker() -> None:
                session = await client.connect(url=url)
                await session.wait_ready()
                sessions.append(session)

            async def run_concurrent_connections() -> None:
                tasks = [asyncio.create_task(coro=connect_worker()) for _ in range(CONCURRENT_CONNECTIONS)]
                await asyncio.gather(*tasks)

            async def close_sessions() -> None:
                await asyncio.gather(*[session.close() for session in sessions])
                sessions.clear()

            for _ in range(WARMUP_ROUNDS):
                loop.run_until_complete(future=run_concurrent_connections())
                loop.run_until_complete(future=close_sessions())
            gc.collect()

            benchmark.pedantic(
                target=lambda: loop.run_until_complete(future=run_concurrent_connections()),
                teardown=lambda: loop.run_until_complete(future=close_sessions()),
                rounds=MEASUREMENT_ROUNDS,
            )  # type: ignore[no-untyped-call]

        statistics = cast(dict[str, Any], benchmark.stats)
        mean_time = statistics["mean"]
        connections_per_second = CONCURRENT_CONNECTIONS / mean_time if mean_time > 0 else 0
        benchmark.extra_info["connections_per_second"] = connections_per_second

    @contextlib.contextmanager
    def _synchronous_client(
        self, *, configuration: ClientConfiguration
    ) -> Generator[tuple[asyncio.AbstractEventLoop, WebTransportClient], None, None]:
        with asyncio.Runner() as runner:
            loop = runner.get_loop()
            stack = contextlib.AsyncExitStack()

            try:
                client = loop.run_until_complete(
                    future=stack.enter_async_context(cm=WebTransportClient(configuration=configuration))
                )
                yield loop, client
            finally:
                loop.run_until_complete(future=stack.aclose())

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
