"""Benchmark for Resource Utilization."""

import asyncio
import gc
import logging
import os
import ssl
from typing import Final

import psutil
import pytest
from pytest_benchmark.fixture import BenchmarkFixture

from pywebtransport import ClientConfiguration, WebTransportClient, WebTransportSession

SERVER_URL_BASE: Final[str] = "https://127.0.0.1:4433"
CONNECTION_COUNT: Final[int] = 3000
STABILIZATION_SECONDS: Final[float] = 5.0

logging.basicConfig(level=logging.CRITICAL, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")


@pytest.fixture
def client_configuration() -> ClientConfiguration:
    return ClientConfiguration(max_connections=4000, connect_timeout=60.0, verify_mode=ssl.CERT_NONE)


class TestResources:

    def test_idle_memory_footprint(
        self, *, benchmark: BenchmarkFixture, client_configuration: ClientConfiguration
    ) -> None:
        url = f"{SERVER_URL_BASE}/latency"
        process = psutil.Process(pid=os.getpid())

        def run_measurement() -> float:
            async def run_full_cycle() -> float:
                gc.collect()
                baseline_memory = float(process.memory_info().rss)

                sessions: list[WebTransportSession] = []

                async with WebTransportClient(configuration=client_configuration) as client:
                    try:
                        semaphore = asyncio.Semaphore(value=100)

                        async def connect_one() -> None:
                            async with semaphore:
                                session = await client.connect(url=url)
                                sessions.append(session)
                                await session.wait_ready()

                        tasks = [asyncio.create_task(coro=connect_one()) for _ in range(CONNECTION_COUNT)]
                        await asyncio.gather(*tasks)

                        await asyncio.sleep(delay=STABILIZATION_SECONDS)

                        gc.collect()

                        current_memory = float(process.memory_info().rss)
                        return max(0.0, current_memory - baseline_memory)

                    finally:
                        if sessions:
                            close_semaphore = asyncio.Semaphore(value=100)

                            async def close_one(*, session: WebTransportSession) -> None:
                                async with close_semaphore:
                                    await session.close()

                            tasks = [asyncio.create_task(coro=close_one(session=session)) for session in sessions]
                            await asyncio.gather(*tasks)

            return asyncio.run(main=run_full_cycle())

        memory_increase = benchmark.pedantic(
            target=run_measurement, iterations=1, rounds=1
        )  # type: ignore[no-untyped-call]

        kb_per_connection = (memory_increase / 1024) / CONNECTION_COUNT
        benchmark.extra_info["memory_per_idle_connection_kb"] = kb_per_connection
