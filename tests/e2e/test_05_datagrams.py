"""E2E test for WebTransport datagrams."""

import asyncio
import logging
import ssl
import sys
import time
from collections.abc import Awaitable, Callable
from typing import Final

from pywebtransport import (
    ClientConfiguration,
    WebTransportClient,
    WebTransportConnectionError,
    initialize_tracing,
)

SERVER_HOST: Final[str] = "127.0.0.1"
SERVER_PORT: Final[int] = 4433
SERVER_URL: Final[str] = f"https://{SERVER_HOST}:{SERVER_PORT}/"
DEBUG_MODE: Final[bool] = "--debug" in sys.argv

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
if DEBUG_MODE:
    logging.getLogger().setLevel(level=logging.DEBUG)
    initialize_tracing()

logger = logging.getLogger(name="test_datagrams")


async def test_basic_datagram() -> bool:
    """Test sending a single datagram and receiving its echo."""
    logger.info("Test 05A: Basic Datagram Echo")
    logger.info("-" * 50)

    configuration = ClientConfiguration(verify_mode=ssl.CERT_NONE)

    try:
        async with WebTransportClient(configuration=configuration) as client:
            async with await client.connect(url=SERVER_URL) as session:
                await session.wait_ready()
                logger.info("Session ready for datagrams")

                test_message = b"Hello, Datagram!"
                expected_response = b"ECHO: " + test_message

                logger.info("Sending datagram: %r", test_message)

                await session.send_datagram(data=test_message)

                logger.info("Waiting for echo...")
                async with asyncio.timeout(delay=5.0):
                    response = await session.read_datagram()

                if response == expected_response:
                    logger.info("SUCCESS: Received correct datagram echo")
                    return True
                else:
                    logger.error("FAILURE: Datagram echo mismatch. Got: %r", response)
                    return False
    except (TimeoutError, WebTransportConnectionError) as e:
        logger.error("FAILURE: Test failed due to connection or timeout issue: %s", e, exc_info=True)
        return False
    except Exception as e:
        logger.error("FAILURE: An unexpected error occurred: %s", e, exc_info=True)
        return False


async def test_multiple_datagrams() -> bool:
    """Test sending multiple datagrams and receiving all echoes."""
    logger.info("Test 05B: Multiple Datagrams")
    logger.info("-" * 50)

    datagram_count = 10
    configuration = ClientConfiguration(verify_mode=ssl.CERT_NONE)

    try:
        async with WebTransportClient(configuration=configuration) as client:
            async with await client.connect(url=SERVER_URL) as session:
                await session.wait_ready()
                logger.info("Sending %d datagrams and awaiting echoes...", datagram_count)

                for index in range(datagram_count):
                    await session.send_datagram(data=f"Datagram message {index + 1}".encode())

                received_datagrams: list[bytes] = []
                try:
                    async with asyncio.timeout(delay=5.0):
                        while len(received_datagrams) < datagram_count:
                            received_datagrams.append(await session.read_datagram())
                except TimeoutError:
                    logger.warning("Receiver timed out")

                if len(received_datagrams) != datagram_count:
                    logger.error(
                        "FAILURE: Expected %d datagrams, but received %d",
                        datagram_count,
                        len(received_datagrams),
                    )
                    return False

                for index, data in enumerate(received_datagrams):
                    expected = f"ECHO: Datagram message {index + 1}".encode()
                    if data != expected:
                        logger.error("FAILURE: Datagram %d mismatch. Got: %r", index + 1, data)
                        return False

                logger.info("SUCCESS: Received %d correct datagram echoes", datagram_count)
                return True

    except Exception as e:
        logger.error("FAILURE: An unexpected error occurred: %s", e, exc_info=True)
        return False


async def test_datagram_sizes() -> bool:
    """Test sending datagrams at and beyond the maximum size."""
    logger.info("Test 05C: Datagram Size Limits")
    logger.info("-" * 50)

    configuration = ClientConfiguration(verify_mode=ssl.CERT_NONE)

    try:
        async with WebTransportClient(configuration=configuration) as client:
            async with await client.connect(url=SERVER_URL) as session:
                await session.wait_ready()
                max_datagram_size = await session.get_max_datagram_size()
                logger.info("Max datagram size: %d", max_datagram_size)

                logger.info("Testing maximum-size datagram...")
                if not await session.send_datagram(data=b"X" * max_datagram_size):
                    logger.error("FAILURE: Maximum-size datagram was dropped")
                    return False

                logger.info("Testing oversized datagram...")
                try:
                    oversized_data = b"X" * configuration.max_send_udp_payload_size
                    await session.send_datagram(data=oversized_data)
                    logger.error("FAILURE: Sending oversized datagram should have raised an exception")
                    return False
                except ValueError as e:
                    logger.info("SUCCESS: Oversized datagram correctly raised ValueError: %s", e)
                    return True
                except Exception as e:
                    logger.error(
                        "FAILURE: Unexpected exception type for oversized datagram: %s (%s)",
                        type(e).__name__,
                        e,
                        exc_info=True,
                    )
                    return False
    except Exception as e:
        logger.error("FAILURE: An unexpected error occurred: %s", e, exc_info=True)
        return False


async def test_datagram_burst() -> bool:
    """Test sending a burst of datagrams in rapid succession."""
    logger.info("Test 05D: Datagram Burst")
    logger.info("-" * 50)

    burst_count = 50
    configuration = ClientConfiguration(verify_mode=ssl.CERT_NONE)

    try:
        async with WebTransportClient(configuration=configuration) as client:
            async with await client.connect(url=SERVER_URL) as session:
                await session.wait_ready()
                logger.info("Starting burst of %d datagrams...", burst_count)
                start_time = time.time()

                tasks = [session.send_datagram(data=f"Burst {index}".encode()) for index in range(burst_count)]
                sent_count = sum(await asyncio.gather(*tasks))
                duration = time.time() - start_time
                rate = burst_count / duration if duration > 0 else float("inf")

                if sent_count != burst_count:
                    logger.error("FAILURE: Only %d/%d datagrams were sent", sent_count, burst_count)
                    return False

                logger.info("SUCCESS: Sent %d datagrams in %.3fs (%.1f datagrams/s)", burst_count, duration, rate)
                return True
    except Exception as e:
        logger.error("FAILURE: An unexpected error occurred: %s", e, exc_info=True)
        return False


async def main() -> int:
    """Run the main entry point for the datagram tests."""
    logger.info("Starting Test 05: Datagrams")

    tests: list[tuple[str, Callable[[], Awaitable[bool]]]] = [
        ("Basic Datagram Echo", test_basic_datagram),
        ("Multiple Datagrams", test_multiple_datagrams),
        ("Datagram Size Limits", test_datagram_sizes),
        ("Datagram Burst", test_datagram_burst),
    ]

    passed = 0
    total = len(tests)

    for test_name, test_function in tests:
        logger.info("")
        try:
            if await test_function():
                logger.info("%s: PASSED", test_name)
                passed += 1
            else:
                logger.error("%s: FAILED", test_name)
        except Exception as e:
            logger.error("%s: CRASHED - %s", test_name, e, exc_info=True)
        await asyncio.sleep(delay=1)

    logger.info("")
    logger.info("=" * 50)
    logger.info("Test 05 Results: %d/%d passed", passed, total)

    if passed == total:
        logger.info("TEST 05 PASSED: All tests successful")
        return 0
    else:
        logger.error("TEST 05 FAILED: Some tests failed")
        return 1


if __name__ == "__main__":
    exit_code = 1
    try:
        exit_code = asyncio.run(main=main())
    except KeyboardInterrupt:
        logger.warning("\nTest interrupted by user")
        exit_code = 130
    except Exception as e:
        logger.critical("Test suite crashed with an unhandled exception: %s", e, exc_info=True)
    finally:
        sys.exit(exit_code)
