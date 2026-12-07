"""Bracha reliable broadcast with handler-based processes.

This follows the blocking example, but each delivered message directly invokes
``handle_message`` instead of resuming a process waiting in ``recv()``.
"""

import pathlib
import sys
from collections import defaultdict
from dataclasses import dataclass

import simpy

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from simpy_ds import Message
from simpy_ds.events import EventNetwork, EventProcess
# from adapters.events_on_blocking import EventNetwork, EventProcess


@dataclass(frozen=True)
class Broadcast:
    value: str
    sequence_number: int
    sender: str


class BrachaProcess(EventProcess):
    def __init__(self, pid: str, network: EventNetwork, n: int, f: int) -> None:
        super().__init__(pid, network)
        self.n = n
        self.f = f
        self.echo_senders: dict[Broadcast, set[str]] = defaultdict(set)
        self.ready_senders: dict[Broadcast, set[str]] = defaultdict(set)
        self.echoed: set[Broadcast] = set()
        self.readied: set[Broadcast] = set()
        self.delivered: set[Broadcast] = set()

    @property
    def echo_quorum(self) -> int:
        return (self.n + self.f) // 2 + 1

    def brb_broadcast(self, value: str, sequence_number: int) -> None:
        broadcast = Broadcast(value, sequence_number, self.pid)
        print(f"{self.env.now:4.1f}  {self.pid} broadcasts INIT {broadcast}")
        self.broadcast(broadcast, tag="init", include_self=True)

    def handle_message(self, message: Message) -> None:
        if message.tag not in {"init", "echo", "ready"}:
            return

        broadcast = message.payload
        if message.tag == "init":
            self._on_init(message.src, broadcast)
        elif message.tag == "echo":
            self._on_echo(message.src, broadcast)
        else:
            self._on_ready(message.src, broadcast)

    def _on_init(self, source: str, broadcast: Broadcast) -> None:
        if source == broadcast.sender:
            self._broadcast_echo_once(broadcast)

    def _on_echo(self, source: str, broadcast: Broadcast) -> None:
        self.echo_senders[broadcast].add(source)
        if len(self.echo_senders[broadcast]) < self.echo_quorum:
            return
        self._broadcast_echo_once(broadcast)
        self._broadcast_ready_once(broadcast)

    def _on_ready(self, source: str, broadcast: Broadcast) -> None:
        self.ready_senders[broadcast].add(source)
        if len(self.ready_senders[broadcast]) >= self.f + 1:
            self._broadcast_ready_once(broadcast)
        if (
            len(self.ready_senders[broadcast]) >= 2 * self.f + 1
            and broadcast not in self.delivered
        ):
            self.delivered.add(broadcast)
            print(
                f"{self.env.now:4.1f}  {self.pid} delivers "
                f"{broadcast.value!r} for ({broadcast.sequence_number}, {broadcast.sender})"
            )

    def _broadcast_echo_once(self, broadcast: Broadcast) -> None:
        if broadcast in self.echoed:
            return
        self.echoed.add(broadcast)
        print(f"{self.env.now:4.1f}  {self.pid} broadcasts ECHO {broadcast}")
        self.broadcast(broadcast, tag="echo", include_self=True)

    def _broadcast_ready_once(self, broadcast: Broadcast) -> None:
        if broadcast in self.readied:
            return
        self.readied.add(broadcast)
        print(f"{self.env.now:4.1f}  {self.pid} broadcasts READY {broadcast}")
        self.broadcast(broadcast, tag="ready", include_self=True)


def main() -> None:
    n, f = 4, 1
    sender = "p0"
    if n <= 3 * f:
        raise ValueError("Bracha reliable broadcast requires n > 3f")

    env = simpy.Environment()
    network = EventNetwork(env, delay=1.0)
    nodes = {
        pid: BrachaProcess(pid, network, n, f)
        for pid in (f"p{i}" for i in range(n))
    }
    nodes[sender].brb_broadcast("lecture starts at 09:00", 1)
    env.run()


if __name__ == "__main__":
    main()
