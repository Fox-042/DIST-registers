"""A blocking-style API implemented on top of ``simpy_ds.events``.

Import ``Network`` and ``Process`` from this module to run a blocking
application over the handler-based network implementation.
"""

from collections.abc import Callable, Iterable
from typing import Any

import simpy

from simpy_ds import Message
from simpy_ds.blocking import Process
from simpy_ds.events import EventNetwork, EventProcess
from simpy_ds_extensions import DuplicatingEventNetwork


class InboxProcess(EventProcess):
    """An event process whose handler inserts messages into one inbox."""

    def __init__(
        self,
        pid: str,
        network: EventNetwork,
        inbox: simpy.FilterStore,
    ) -> None:
        self.inbox = inbox
        super().__init__(pid, network)

    def handle_message(self, message: Message) -> None:
        self.inbox.put(message)


class Network:
    """Expose inboxes and ``recv()`` while using ``EventNetwork`` underneath."""

    event_network_type = EventNetwork

    def __init__(
        self,
        env: simpy.Environment,
        nodes: Iterable[str] = (),
        *,
        delay: float | Callable[[Message], float] = 1.0,
        drop_rate: float = 0.0,
        seed: int | None = None,
        **network_options: Any,
    ) -> None:
        self.env = env
        self._network = self.event_network_type(
            env,
            delay=delay,
            drop_rate=drop_rate,
            seed=seed,
            **network_options,
        )
        self._inboxes: dict[str, simpy.FilterStore] = {}
        self._processes: dict[str, InboxProcess] = {}
        for node in nodes:
            self.add_node(node)

    @property
    def nodes(self) -> tuple[str, ...]:
        return tuple(self._inboxes)

    @property
    def trace(self):
        return self._network.trace

    def add_node(self, node: str) -> None:
        if node in self._inboxes:
            return
        inbox = simpy.FilterStore(self.env)
        self._inboxes[node] = inbox
        self._processes[node] = InboxProcess(node, self._network, inbox)

    def send(self, src: str, dst: str, payload: Any = None, *, tag: str = "message"):
        return self._network.send(src, dst, payload, tag=tag)

    def broadcast(
        self,
        src: str,
        dsts: Iterable[str] | None = None,
        payload: Any = None,
        *,
        tag: str = "message",
        include_self: bool = False,
    ):
        return self._network.broadcast(
            src,
            dsts,
            payload,
            tag=tag,
            include_self=include_self,
        )

    def recv(self, node: str, predicate=None):
        if predicate is None:
            predicate = lambda _message: True
        return self._inboxes[node].get(predicate)

    def inbox_size(self, node: str) -> int:
        return len(self._inboxes[node].items)


class DuplicatingNetwork(Network):
    """The blocking adapter backed by ``DuplicatingEventNetwork``."""

    event_network_type = DuplicatingEventNetwork
