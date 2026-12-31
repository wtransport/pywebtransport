"""E2E test for basic WebTransport connections."""

import asyncio
import logging
import socket
import ssl
import sys
import time
from typing import Final

from pywebtransport import (
    ClientConfiguration,
    SessionState,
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

logger = logging.getLogger(name="test_basic_connection")


async def test_server_reachability() -> bool:
    """Perform a pre-check for server reachability via a simple UDP packet."""
    logger.info("Pre-check: Testing server reachability...")

    try:
        probe_socket = socket.socket(family=socket.AF_INET, type=socket.SOCK_DGRAM)
        probe_socket.settimeout(2.0)
        try:
            probe_socket.sendto(b"ping", (SERVER_HOST, SERVER_PORT))
            logger.info("Server port %d (UDP) is reachable", SERVER_PORT)
            return True
        except socket.error as e:
            logger.warning("UDP probe failed: %s", e, exc_info=True)
            return True
        finally:
            probe_socket.close()
    except Exception as e:
        logger.error("Reachability pre-check failed unexpectedly: %s", e, exc_info=True)
        return False


async def test_basic_connection() -> bool:
    """Test the establishment of a basic WebTransport connection."""
    logger.info("Test 01: Basic WebTransport Connection")
    logger.info("-" * 50)

    configuration = ClientConfiguration(verify_mode=ssl.CERT_NONE)
    logger.info("Target server: %s", SERVER_URL)
    logger.info("Configuration: timeout=%fs, verify_mode=CERT_NONE", configuration.connect_timeout)

    try:
        async with WebTransportClient(configuration=configuration) as client:
            logger.info("Client activated, attempting connection...")
            start_time = time.time()
            async with await client.connect(url=SERVER_URL) as session:
                await session.wait_ready()
                connect_time = time.time() - start_time
                diagnostics = await session.diagnose()

                logger.info("Connection established")
                logger.info("   - Connection time: %.3fs", connect_time)
                logger.info("   - Session ID: %d", session.session_id)
                logger.info("   - Session state: %s", diagnostics.state)

                if diagnostics.state != SessionState.CONNECTED:
                    logger.error("FAILURE: Session not in CONNECTED state")
                    return False

                logger.info("SUCCESS: Session is in CONNECTED state")
                return True
    except (TimeoutError, WebTransportConnectionError) as e:
        logger.error("FAILURE: Connection error: %s", e, exc_info=True)
        logger.error("Possible issues:")
        logger.error("   - Server not running")
        logger.error("   - Wrong server address/port")
        logger.error("   - Network connectivity problems")
        return False
    except Exception as e:
        logger.error("FAILURE: Unexpected error: %s", e, exc_info=True)
        logger.error("This might be a bug in the WebTransport implementation")
        return False


async def main() -> int:
    """Run the main entry point for the basic connection test."""
    logger.info("Starting Test 01: Basic Connection")
    logger.info("")

    if not await test_server_reachability():
        logger.error("Please start the server first:")
        logger.error("   python tests/e2e/test_00_e2e_server.py")
        return 1

    logger.info("")
    success = await test_basic_connection()
    logger.info("")
    logger.info("=" * 50)

    if success:
        logger.info("TEST 01 PASSED: All tests successful")
        return 0
    else:
        logger.error("TEST 01 FAILED: Some tests failed")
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
