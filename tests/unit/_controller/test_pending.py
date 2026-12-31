"""Unit tests for the pywebtransport._controller.pending module."""

import pytest

from pywebtransport._controller.pending import PendingCommandManager


class TestPendingCommandManager:

    @pytest.fixture
    def manager(self) -> PendingCommandManager:
        return PendingCommandManager()

    async def test_complete_command_already_done(self, manager: PendingCommandManager) -> None:
        command_id, future = manager.create_command(exception_factory=None)
        future.set_result("initial")

        manager.complete_command(command_id=command_id, result="new")

        assert future.result() == "initial"
        assert command_id not in manager._commands

    async def test_complete_command_already_done_releases_result(self, manager: PendingCommandManager) -> None:
        released: list[object] = []
        command_id, future = manager.create_command(
            exception_factory=None, resolver=lambda result: f"resolved_{result}", releaser=released.append
        )
        future.cancel()

        manager.complete_command(command_id=command_id, result="raw")

        assert released == ["resolved_raw"]
        assert command_id not in manager._commands

    async def test_complete_command_nonexistent(self, manager: PendingCommandManager) -> None:
        command_id, future = manager.create_command(exception_factory=None)

        manager.complete_command(command_id=999, result="data")

        assert not future.done()
        assert command_id in manager._commands

    async def test_complete_command_resolver_success(self, manager: PendingCommandManager) -> None:
        command_id, future = manager.create_command(
            exception_factory=None, resolver=lambda result: f"resolved_{result}"
        )

        manager.complete_command(command_id=command_id, result="raw")

        assert future.result() == "resolved_raw"
        assert command_id not in manager._commands

    async def test_complete_command_success(self, manager: PendingCommandManager) -> None:
        command_id, future = manager.create_command(exception_factory=None)

        manager.complete_command(command_id=command_id, result="success_payload")

        assert future.done()
        assert future.result() == "success_payload"
        assert command_id not in manager._commands

    async def test_create_command_generates_unique_ids(self, manager: PendingCommandManager) -> None:
        command_id1, _ = manager.create_command(exception_factory=None)
        command_id2, _ = manager.create_command(exception_factory=None)

        assert command_id1 != command_id2
        assert len(manager._commands) == 2

    async def test_evict_command(self, manager: PendingCommandManager) -> None:
        command_id, _ = manager.create_command(exception_factory=None)

        manager.evict_command(command_id=command_id)

        assert command_id not in manager._commands
        manager.evict_command(command_id=command_id)

    async def test_fail_command_already_done(self, manager: PendingCommandManager) -> None:
        command_id, future = manager.create_command(exception_factory=None)
        future.set_result("done")
        exception = ValueError("error")

        manager.fail_command(command_id=command_id, exception=exception)

        assert future.result() == "done"
        assert command_id not in manager._commands

    async def test_fail_command_nonexistent(self, manager: PendingCommandManager) -> None:
        command_id, future = manager.create_command(exception_factory=None)

        manager.fail_command(command_id=888, exception=RuntimeError())

        assert not future.done()
        assert command_id in manager._commands

    async def test_fail_command_success(self, manager: PendingCommandManager) -> None:
        command_id, future = manager.create_command(exception_factory=None)
        exception = ValueError("invalid command")

        manager.fail_command(command_id=command_id, exception=exception)

        assert future.done()
        assert future.exception() == exception
        assert command_id not in manager._commands

    def test_init(self, manager: PendingCommandManager) -> None:
        assert manager._commands == {}
        assert not hasattr(manager, "__dict__")

    async def test_return_all_with_mixed_states(self, manager: PendingCommandManager) -> None:
        exception = RuntimeError("connection lost")
        _, future1 = manager.create_command(exception_factory=lambda: exception)
        _, future2 = manager.create_command(exception_factory=lambda: exception)
        future1.set_result("already_done")

        manager.return_all()

        assert future1.result() == "already_done"
        assert future2.done()
        assert future2.exception() == exception
        assert len(manager._commands) == 0

    async def test_return_command_already_done(self, manager: PendingCommandManager) -> None:
        command_id, future = manager.create_command(exception_factory=None)
        future.set_result("done")

        manager.return_command(command_id=command_id)

        assert future.result() == "done"
        assert command_id not in manager._commands

    async def test_return_command_nonexistent(self, manager: PendingCommandManager) -> None:
        command_id, future = manager.create_command(exception_factory=None)

        manager.return_command(command_id=777)

        assert not future.done()
        assert command_id in manager._commands

    async def test_return_command_success(self, manager: PendingCommandManager) -> None:
        exception = ValueError("invalid command")
        command_id, future = manager.create_command(exception_factory=lambda: exception)

        manager.return_command(command_id=command_id)

        assert future.done()
        assert future.exception() == exception
        assert command_id not in manager._commands

    async def test_return_command_without_exception_factory(self, manager: PendingCommandManager) -> None:
        command_id, future = manager.create_command(exception_factory=None)

        manager.return_command(command_id=command_id)

        assert future.done()
        assert future.result() is None
        assert command_id not in manager._commands
