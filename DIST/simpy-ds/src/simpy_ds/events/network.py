"""A handler-based asynchronous message-passing network."""

from __future__ import annotations

from collections.abc import Callable

import simpy

from .._network import Delay, _NetworkBase
from ..message import Message

MessageHandler = Callable[[Message], None]


class EventNetwork(_NetworkBase):
    """Lossy asynchronous links that deliver messages to node handlers.

    Each node has exactly one registered message handler. A delivered message
    calls that handler immediately at its delivery time; this network has no
    inboxes and no blocking receive operation.
    """

    def __init__(
        self,
        env: simpy.Environment,
        *,
        delay: Delay = 1.0,
        drop_rate: float = 0.0,
        seed: int | None = None,
    ) -> None:
        super().__init__(env, delay=delay, drop_rate=drop_rate, seed=seed)
        self._handlers: dict[str, MessageHandler] = {}

    @property
    def nodes(self) -> tuple[str, ...]:
        """Return registered node identifiers."""
        return tuple(self._handlers)

    def register_handler(self, node: str, handler: MessageHandler) -> None:
        """Register the one message handler for ``node``."""
        if node in self._handlers:
            raise ValueError(f"node already has a handler: {node!r}")
        self._handlers[node] = handler

    def _deliver_locally(self, message: Message) -> None:
        self._handlers[message.dst](message)

    def _require_node(self, node: str) -> None:
        if node not in self._handlers:
            raise KeyError(f"unknown node: {node!r}")
