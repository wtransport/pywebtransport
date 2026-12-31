"""Benchmark for Stream Throughput."""

import asyncio
import contextlib
import gc
import logging
import ssl
from collections.abc import Callable, Coroutine, Generator
from typing import Any, Final, cast

import pytest
from pytest_benchmark.fixture import BenchmarkFixture

from pywebtransport import (
    ClientConfiguration,
    WebTransportBidirectionalStream,
    WebTransportClient,
    WebTransportSession,
)

SERVER_URL_BASE: Final[str] = "https://127.0.0.1:4433"
WARMUP_ROUNDS: Final[int] = 5
CHUNK_SIZE: Final[int] = 65536
PAYLOAD_SIZE: Final[int] = 100 * 1024 * 1024
STREAMS_PER_ROUND: Final[int] = 4
STATIC_VIEW: Final[memoryview] = memoryview(b"x" * PAYLOAD_SIZE)

logging.basicConfig(level=logging.CRITICAL, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")


@pytest.fixture
def client_configuration() -> ClientConfiguration:
    return ClientConfiguration(verify_mode=ssl.CERT_NONE)


class TestStreamThroughput:

    def test_upload_throughput(self, *, benchmark: BenchmarkFixture, client_configuration: ClientConfiguration) -> None:
        async def upload_worker(session: WebTransportSession) -> int:
            stream = await session.create_bidirectional_stream()
            await self._write_payload(stream=stream)
            await stream.read_all()
            return PAYLOAD_SIZE

        self._run_benchmark_scenario(
            benchmark=benchmark,
            client_configuration=client_configuration,
            endpoint="/discard",
            stream_handler=upload_worker,
        )

    def test_download_throughput(
        self, *, benchmark: BenchmarkFixture, client_configuration: ClientConfiguration
    ) -> None:
        command = str(PAYLOAD_SIZE).encode()

        async def download_worker(session: WebTransportSession) -> int:
            stream = await session.create_bidirectional_stream()
            await stream.write(data=command, end_stream=True)
            received = 0
            while True:
                chunk = await stream.read(max_size=PAYLOAD_SIZE)
                if not chunk:
                    break
                received += len(chunk)
            return received

        self._run_benchmark_scenario(
            benchmark=benchmark,
            client_configuration=client_configuration,
            endpoint="/produce",
            stream_handler=download_worker,
        )

    def test_duplex_throughput(self, *, benchmark: BenchmarkFixture, client_configuration: ClientConfiguration) -> None:
        async def duplex_worker(session: WebTransportSession) -> int:
            stream = await session.create_bidirectional_stream()

            async def sender() -> int:
                await self._write_payload(stream=stream)
                return PAYLOAD_SIZE

            async def receiver() -> int:
                received = 0
                while True:
                    chunk = await stream.read(max_size=PAYLOAD_SIZE)
                    if not chunk:
                        break
                    received += len(chunk)
                return received

            results = await asyncio.gather(sender(), receiver())
            return sum(results)

        self._run_benchmark_scenario(
            benchmark=benchmark,
            client_configuration=client_configuration,
            endpoint="/duplex",
            stream_handler=duplex_worker,
        )

    def _run_benchmark_scenario(
        self,
        *,
        benchmark: BenchmarkFixture,
        client_configuration: ClientConfiguration,
        endpoint: str,
        stream_handler: Callable[[WebTransportSession], Coroutine[Any, Any, int]],
    ) -> None:
        url = f"{SERVER_URL_BASE}{endpoint}"

        with self._synchronous_session(configuration=client_configuration, url=url) as (loop, session):

            async def run_scenario() -> int:
                results = await asyncio.gather(*[stream_handler(session) for _ in range(STREAMS_PER_ROUND)])
                return sum(results)

            for _ in range(WARMUP_ROUNDS):
                loop.run_until_complete(future=run_scenario())
            gc.collect()

            transferred = benchmark(function_to_benchmark=lambda: loop.run_until_complete(future=run_scenario()))

        statistics = cast(dict[str, Any], benchmark.stats)
        mean_time = statistics["mean"]

        total_mb = transferred / (1024 * 1024)
        throughput = total_mb / mean_time if mean_time > 0 else 0
        benchmark.extra_info["throughput_mb_s"] = throughput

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

    async def _write_payload(self, *, stream: WebTransportBidirectionalStream) -> None:
        for offset in range(0, PAYLOAD_SIZE, CHUNK_SIZE):
            await stream.write(data=STATIC_VIEW[offset : offset + CHUNK_SIZE])
        await stream.write(data=b"", end_stream=True)
