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
        process_id: int,
        network: Network,
        writer_id: int,
        all_pids: list[int],
        init_val: Any = None,
    ) -> None:
        super().__init__(process_id, network)
        self.writer_id = writer_id
        self.all_pids = all_pids
        self.quorum = len(all_pids) // 2 + 1
        self.state = ReplicaState(sequence=0, value=init_val)
        self._operation_counter: int = 0

    def _next_operation_id(self) -> int:
        self._operation_counter += 1
        return self._operation_counter

    def run(self):
        while True:
            message = yield self.recv(
                lambda msg: msg.tag in
                ("WRITE", "READ_QUERY", "WRITE_BACK")
            )
            if message.tag == "WRITE":
                operation_id, sequence, value = message.payload
                if sequence > self.state.sequence:
                    self.state = ReplicaState(sequence=sequence, value=value)
                self.send(
                    message.src,
                    operation_id,
                    tag="ACK"
                )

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
                self.send(
                    message.src,
                    operation_id,
                    tag="WB_ACK"
                )

    def write(self, value: Any):
        if self.pid != self.writer_id:
            return

        next_sequence = self.state.seq + 1
        self.state = ReplicaState(seq=next_sequence, value=value)
        operation_id = self._next_operation_id()

        acknowledges = {self.pid}
        for state in self.all_pids:
            if state != self.pid:
                self.send(
                    state,
                    (operation_id, next_sequence, value),
                    tag="WRITE"
                )

        while len(acknowledges) < self.quorum:
            message = yield self.recv(
                lambda msg: msg.tag == "ACK"
                and m.payload == operation_id
            )
            acknowledges.add(message.src)

    def read(self):
        operation_id = self._next_operation_id()
        replies: dict[int, tuple[int, Any]] = {
            self.pid: (self.state.sequence, self.state.value)
        }

        for state in self.all_pids:
            if state != self.pid:
                self.send(
                    state,
                    operation_id,
                    tag="READ_QUERY"
                )

        while len(replies) < self.quorum:
            message = yield self.recv(
                lambda msg: msg.tag == "READ_REPLY"
                and m.payload[0] == operation_id
            )
            _, sequence, value = message.payload
            replies[message.src] = (sequence, value)

        best_sequence, best_value = max(replies.value(), key=lambda answers: answers[0])

        wb_id = self._next_operation_id()
        wb_acknowledges = {self.pid}
        if best_sequence > self.state.sequence:
            self.state = ReplicaState(sequence=best_sequence, value=best_value)

        for state in self.all_pids:
            if state != self.pid:
                self.send(
                    state,
                    (wb_id, best_sequence, best_value),
                    tag="WRITE_BACK"
                )

        while len(wb_acknowledges) < self.quorum:
            message = yield self.recv(
                lambda m: m.tag == "WB_ACK"
                and m.payload == wb_id
            )
            wb_acknowledges.add(message.src)

        return best_value