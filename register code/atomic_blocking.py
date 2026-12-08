from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from simpy_ds.blocking import Network, Process


@dataclass
class ReplicaState:
    sequence: int = 0
    value: Any = None


class SWMRAtomicBlocking(Process):
    def __init__(
        self,
        process_id: str,
        network: Network,
        writer_id: str,
        all_pids: list[str],
        init_value: Any = None,
    ) -> None:
        super().__init__(process_id, network)
        self.writer_id = writer_id
        self.all_pids = all_pids
        self.quorum: int = len(all_pids) // 2 + 1
        self.state = ReplicaState(sequence=0, value=init_value)
        self._operation_counter: int = 0

    def _next_operation_id(self) -> int:
        self._operation_counter += 1
        return self._operation_counter

    def run(self):
        while True:
            message = yield self.recv(
                lambda message: message.tag in ("WRITE", "READ_QUERY", "WRITE_BACK")
            )
            if message.tag == "WRITE":
                operation_id, sequence, value = message.payload
                if sequence > self.state.sequence:
                    self.state = ReplicaState(sequence=sequence, value=value)
                self.send(message.src, operation_id, tag="ACK")

            elif message.tag == "READ_QUERY":
                operation_id = message.payload
                self.send(
                    message.src,
                    (operation_id, self.state.sequence, self.state.value),
                    tag="READ_REPLY",
                )

            elif message.tag == "WRITE_BACK":
                operation_id, sequence, value = message.payload
                if sequence > self.state.sequence:
                    self.state = ReplicaState(sequence=sequence, value=value)
                self.send(message.src, operation_id, tag="WB_ACK")

    def write(self, value: Any):
        if self.pid != self.writer_id:
            return

        next_sequence = self.state.sequence + 1
        self.state = ReplicaState(sequence=next_sequence, value=value)
        operation_id = self._next_operation_id()

        acknowledgements: set[str] = {self.pid}
        for peer in self.all_pids:
            if peer != self.pid:
                self.send(peer, (operation_id, next_sequence, value), tag="WRITE")

        while len(acknowledgements) < self.quorum:
            message = yield self.recv(
                lambda message: message.tag == "ACK"
                and message.payload == operation_id
            )
            acknowledgements.add(message.src)

    def read(self):
        operation_id = self._next_operation_id()
        replies: dict[str, tuple[int, Any]] = {
            self.pid: (self.state.sequence, self.state.value)
        }

        for peer in self.all_pids:
            if peer != self.pid:
                self.send(peer, operation_id, tag="READ_QUERY")

        while len(replies) < self.quorum:
            message = yield self.recv(
                lambda message: message.tag == "READ_REPLY"
                and message.payload[0] == operation_id
            )
            _, sequence, value = message.payload
            replies[message.src] = (sequence, value)

        best_sequence, best_value = max(
            replies.values(), key=lambda reply: reply[0]
        )

        write_back_id = self._next_operation_id()
        write_back_acknowledgements: set[str] = {self.pid}
        if best_sequence > self.state.sequence:
            self.state = ReplicaState(sequence=best_sequence, value=best_value)

        for peer in self.all_pids:
            if peer != self.pid:
                self.send(
                    peer,
                    (write_back_id, best_sequence, best_value),
                    tag="WRITE_BACK",
                )

        while len(write_back_acknowledgements) < self.quorum:
            message = yield self.recv(
                lambda message: message.tag == "WB_ACK"
                and message.payload == write_back_id
            )
            write_back_acknowledgements.add(message.src)

        return best_value