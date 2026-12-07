"""Trace Bracha reliable broadcast, following the lecture pseudocode.

This is a small, lossless teaching example for n = 4 and f = 1. It implements
the three receive handlers shown on the slides:

    brb_broadcast:  INIT(value, sequence_number, sender)
    receive INIT:    broadcast ECHO once
    receive ECHO:    at q = floor((n + f) / 2) + 1, ECHO and READY once
    receive READY:   at f + 1, relay READY; at 2f + 1, deliver

It is not a complete Byzantine-fault simulator. In particular, it assumes one
correct sender, no message loss, and one broadcast instance.

Run it from the repository root:

    python examples/blocking/bracha_double_echo.py
"""

import pathlib
import sys
from collections import defaultdict
from dataclasses import dataclass

import simpy

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from simpy_ds.blocking import Network, Process
# from adapters.blocking_on_events import Network, Process


@dataclass(frozen=True)
class Broadcast:
    """The (value, sequence_number, sender) tuple from the pseudocode."""

    value: str
    sequence_number: int
    sender: str


class BrachaProcess:
    """One correct process, written to mirror the three pseudocode handlers."""

    def __init__(self, process: Process, n: int, f: int) -> None:
        self.process = process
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

    def brb_broadcast(self, value: str, sequence_number: int):
        """Pseudocode operation: broadcast INIT(value, sequence_number, self)."""
        broadcast = Broadcast(value, sequence_number, self.process.pid)
        print(f"{self.process.env.now:4.1f}  {self.process.pid} broadcasts INIT {broadcast}")
        self.process.broadcast(broadcast, tag="init", include_self=True)

    def run(self):
        while True:
            message = yield self.process.recv(
                lambda msg: msg.tag in {"init", "echo", "ready"}
            )
            broadcast = message.payload

            if message.tag == "init":
                self._on_init(message.src, broadcast)
            elif message.tag == "echo":
                self._on_echo(message.src, broadcast)
            else:
                self._on_ready(message.src, broadcast)

    def _on_init(self, source: str, broadcast: Broadcast):
        """When INIT(m, sn) is received from p_j, broadcast ECHO once."""
        if source == broadcast.sender:
            self._broadcast_echo_once(broadcast)

    def _on_echo(self, source: str, broadcast: Broadcast):
        """When ECHO is received, apply the ECHO-quorum rules from the slides."""
        self.echo_senders[broadcast].add(source)
        if len(self.echo_senders[broadcast]) < self.echo_quorum:
            return

        self._broadcast_echo_once(broadcast)
        self._broadcast_ready_once(broadcast)

    def _on_ready(self, source: str, broadcast: Broadcast):
        """When READY is received, relay or deliver at the two READY thresholds."""
        self.ready_senders[broadcast].add(source)

        if len(self.ready_senders[broadcast]) >= self.f + 1:
            self._broadcast_ready_once(broadcast)

        if (
            len(self.ready_senders[broadcast]) >= 2 * self.f + 1
            and broadcast not in self.delivered
        ):
            self.delivered.add(broadcast)
            print(
                f"{self.process.env.now:4.1f}  {self.process.pid} delivers "
                f"{broadcast.value!r} for ({broadcast.sequence_number}, {broadcast.sender})"
            )

    def _broadcast_echo_once(self, broadcast: Broadcast):
        if broadcast in self.echoed:
            return
        self.echoed.add(broadcast)
        print(f"{self.process.env.now:4.1f}  {self.process.pid} broadcasts ECHO {broadcast}")
        self.process.broadcast(broadcast, tag="echo", include_self=True)

    def _broadcast_ready_once(self, broadcast: Broadcast):
        if broadcast in self.readied:
            return
        self.readied.add(broadcast)
        print(f"{self.process.env.now:4.1f}  {self.process.pid} broadcasts READY {broadcast}")
        self.process.broadcast(broadcast, tag="ready", include_self=True)


def main():
    n, f = 4, 1
    sender = "p0"

    if n <= 3 * f:
        raise ValueError("Bracha reliable broadcast requires n > 3f")

    env = simpy.Environment()
    network = Network(env, nodes=[f"p{i}" for i in range(n)], delay=1.0)
    nodes = {pid: BrachaProcess(Process(pid, network), n, f) for pid in network.nodes}

    for node in nodes.values():
        env.process(node.run())
    nodes[sender].brb_broadcast("lecture starts at 09:00", 1)
    env.run()


if __name__ == "__main__":
    main()
