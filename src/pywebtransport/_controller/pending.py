"""Pending command manager."""

from __future__ import annotations

__all__: list[str] = []

import asyncio
import itertools
from collections.abc import Callable
from typing import Any

from pywebtransport.types import CommandId


class PendingCommandManager:

    __slots__ = ("_counter", "_commands")

    def __init__(self) -> None:
        self._counter = itertools.count()
        self._commands: dict[
            CommandId, tuple[asyncio.Future[Any], Callable[[Any], Any] | None, Callable[[Any], None] | None]
        ] = {}

    def complete_command(self, *, command_id: CommandId, result: Any) -> None:
        command = self._commands.pop(command_id, None)
        if command is None:
            return

        future, resolver, releaser = command
        consumer = releaser if future.done() else future.set_result
        if consumer is None:
            return

        consumer(resolver(result) if resolver is not None else result)

    def create_command(
        self, *, resolver: Callable[[Any], Any] | None = None, releaser: Callable[[Any], None] | None = None
    ) -> tuple[CommandId, asyncio.Future[Any]]:
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        command_id = next(self._counter)
        self._commands[command_id] = (future, resolver, releaser)
        return command_id, future

    def evict_command(self, *, command_id: CommandId) -> None:
        self._commands.pop(command_id, None)

    def fail_all(self, *, exception: Exception) -> None:
        while self._commands:
            _, (future, _, _) = self._commands.popitem()
            if not future.done():
                future.set_exception(exception)

    def fail_command(self, *, command_id: CommandId, exception: Exception) -> None:
        command = self._commands.pop(command_id, None)
        if command is None:
            return

        future, _, _ = command
        if not future.done():
            future.set_exception(exception)
