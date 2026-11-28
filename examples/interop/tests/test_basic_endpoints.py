"""Core WebTransport endpoints compliance test client."""

import asyncio
import json
import logging
import ssl
import sys
import time
import traceback
from collections.abc import AsyncGenerator, Callable, Coroutine
from contextlib import asynccontextmanager
from dataclasses import asdict
from typing import Any, Final

from pywebtransport import ClientConfig, WebTransportClient, WebTransportSession
from pywebtransport.session import SessionDiagnostics

SERVER_HOST: Final[str] = "127.0.0.1"
SERVER_PORT: Final[int] = 4433
TIMEOUT: Final[float] = 15.0

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(name="test_basic_endpoints")


class TestFailure(Exception):
    """Exception raised when a test assertion fails."""


class BasicEndpointsTest:
    """Basic endpoints compliance test runner."""

    TEST_MAX_RETRIES: Final[int] = 3
    TEST_RETRY_DELAY: Final[float] = 1.0

    def __init__(self) -> None:
        """Initialize the test runner."""
        self._config = ClientConfig(verify_mode=ssl.CERT_NONE)
        self._results: list[tuple[str, bool, str]] = []

    async def run(self) -> None:
        """Execute all defined compliance tests."""
        logger.info("Starting Basic Endpoints tests")
        logger.info("Target: https://%s:%d", SERVER_HOST, SERVER_PORT)

        tests: list[Callable[[], Coroutine[Any, Any, None]]] = [
            self.test_01_echo_endpoint,
            self.test_02_stats_endpoint,
        ]

        for test in tests:
            await self._run_test(test_function=test)

        self._print_results()

    async def test_01_echo_endpoint(self) -> None:
        """Test /echo: Bidirectional stream and datagram echo."""
        url = self._build_url(path="/echo")
        async with self._connect(url=url) as session:
            payload = b"Hello, WebTransport!"
            stream = await session.create_bidirectional_stream()
            await stream.write(data=payload, end_stream=True)
            response = await stream.read_all()

            if response != payload:
                raise TestFailure(f"Stream Echo mismatch. Sent: {payload!r}, Recv: {response!r}")
            logger.info("[PASS] Stream Echo verified")

            datagram_payload = b"Datagram Test"
            await session.send_datagram(data=datagram_payload)

            try:
                async with asyncio.timeout(delay=TIMEOUT):
                    received_datagram = await session.read_datagram()
            except asyncio.TimeoutError:
                raise TestFailure("Server did not echo datagram") from None

            if received_datagram != datagram_payload:
                raise TestFailure(f"Datagram Echo mismatch. Sent: {datagram_payload!r}, Recv: {received_datagram!r}")
            logger.info("[PASS] Datagram Echo verified")

    async def test_02_stats_endpoint(self) -> None:
        """Test /stats: Request session diagnostics."""
        url = self._build_url(path="/stats")
        async with self._connect(url=url) as session:
            stream = await session.create_bidirectional_stream()
            await stream.write(data=b"", end_stream=True)
            data = await stream.read_all()

            try:
                diagnostics = SessionDiagnostics(**json.loads(s=data.decode(encoding="utf-8")))
            except Exception as e:
                raise TestFailure(f"Failed to parse session diagnostics: {e}") from e

            pretty_json = json.dumps(obj=asdict(obj=diagnostics), indent=2, default=str)
            logger.info("[PASS] Session Stats Received:\n%s", pretty_json)

    def _build_url(self, *, path: str) -> str:
        """Construct the connection URL."""
        return f"https://{SERVER_HOST}:{SERVER_PORT}{path}"

    @asynccontextmanager
    async def _connect(self, *, url: str) -> AsyncGenerator[WebTransportSession, None]:
        """Establish a new WebTransport session context for testing."""
        async with WebTransportClient(config=self._config) as client:
            async with await client.connect(url=url) as session:
                await session.wait_ready()
                yield session

    async def _execute_test_with_retry(
        self, *, name: str, test_function: Callable[[], Coroutine[Any, Any, None]]
    ) -> None:
        """Execute a test case with retries."""
        for attempt in range(1, self.TEST_MAX_RETRIES + 1):
            try:
                await test_function()
                self._results.append((name, True, ""))
                return
            except TestFailure as e:
                if attempt == self.TEST_MAX_RETRIES:
                    logger.error("FAILURE: %s - %s", name, e)
                    self._results.append((name, False, str(e)))
                else:
                    logger.warning("RETRY: %s failed (%s) - attempt %d/%d", name, e, attempt, self.TEST_MAX_RETRIES)
                    await asyncio.sleep(delay=self.TEST_RETRY_DELAY)
            except Exception as e:
                if attempt == self.TEST_MAX_RETRIES:
                    logger.error("ERROR:   %s - %s", name, e)
                    traceback.print_exc()
                    self._results.append((name, False, f"Exception: {e}"))
                else:
                    logger.warning("RETRY: %s error (%s) - attempt %d/%d", name, e, attempt, self.TEST_MAX_RETRIES)
                    await asyncio.sleep(delay=self.TEST_RETRY_DELAY)

    def _print_results(self) -> None:
        """Output the final test report."""
        logger.info("-" * 60)
        passed = sum(1 for _, success, _ in self._results if success)
        total = len(self._results)
        logger.info("Compliance Result: %d/%d passed", passed, total)
        if passed != total:
            sys.exit(1)

    async def _run_test(self, *, test_function: Callable[[], Coroutine[Any, Any, None]]) -> None:
        """Execute a single test case with logging and error handling."""
        name = test_function.__name__
        logger.info("RUNNING: %s", name)
        start_time = time.time()
        await self._execute_test_with_retry(name=name, test_function=test_function)
        duration = time.time() - start_time
        if self._results[-1][1]:
            logger.info("SUCCESS: %s (%.3fs)", name, duration)


async def main() -> None:
    """Run the compliance suite."""
    test = BasicEndpointsTest()
    await test.run()


if __name__ == "__main__":
    try:
        asyncio.run(main=main())
    except KeyboardInterrupt:
        pass
