from __future__ import annotations

from collections.abc import Callable, Iterable

import simpy

from .._network import Delay, _NetworkBase
from ..message import Message

Predicate = Callable[[Message], bool]


class Network(_NetworkBase):
    """Message-passing network built from SimPy events and inboxes.

    Each node has one inbox. Sending a message schedules a SimPy timeout for
    the configured delay, then inserts the message in the destination inbox.
    A message is either dropped or delivered exactly once.
    """

    def __init__(
        self,
        env: simpy.Environment,
        nodes: Iterable[str] = (),
        *,
        delay: Delay = 1.0,
        drop_rate: float = 0.0,
        seed: int | None = None,
    ) -> None:
        super().__init__(env, delay=delay, drop_rate=drop_rate, seed=seed)
        self._inboxes: dict[str, simpy.FilterStore] = {}
        for node in nodes:
            self.add_node(node)

    @property
    def nodes(self) -> tuple[str, ...]:
        """Return the known node identifiers."""
        return tuple(self._inboxes)

    def add_node(self, node: str) -> None:
        """Add a node and its inbox if it does not already exist."""
        if node not in self._inboxes:
            self._inboxes[node] = simpy.FilterStore(self.env)

    def recv(
        self,
        node: str,
        predicate: Predicate | None = None,
    ) -> simpy.FilterStoreGet:
        """Wait for the next message accepted by ``predicate``."""
        self._require_node(node)
        if predicate is None:
            predicate = lambda _message: True
        return self._inboxes[node].get(predicate)

    def inbox_size(self, node: str) -> int:
        """Return the number of queued messages in a node inbox."""
        self._require_node(node)
        return len(self._inboxes[node].items)

    def _deliver_locally(self, message: Message) -> None:
        self._inboxes[message.dst].put(message)

    def _require_node(self, node: str) -> None:
        if node not in self._inboxes:
            raise KeyError(f"unknown node: {node!r}")
