from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable


@dataclass
class ReplicaState:
    sequence: int = 0
    value: Any = None


class SWMRRegularEvents:
    def __init__(
        self,
        send_function: Callable[[int, dict[str, Any]], None],
        process_id: int,
        writer_id: int,
        all_pids: list[int],
        init_value: Any = None,
    ):
        self._send = send_function
        self.pid = process_id
        self.writer_id = writer_id
        self.all_pids = all_pids
        self.quorum = len(all_pids) // 2 + 1
        self.state = ReplicaState(sequence=0, value=init_value)
        self._operation_counter: int = 0

        self._pending_write: dict[str, Any] | None = None
        self._pending_read: dict[str, Any] | None = None

    def _next_operation_id(self) -> int:
        self._operation_counter += 1
        return self._operation_counter

    def start_write(
        self, value: Any, on_complete: Callable[[], None]
    ) -> None:
        if(self.pid != self.writer_id):
            on_complete()            
            return
        
        next_sequence = self.state.sequence + 1
        self.state = ReplicaState(sequence=next_sequence, value=value)
        operation_id = self._next_operation_id()
        self._pending_write = {
            "op_id": operation_id,
            "acks": {self.pid},
            "on_complete": on_complete,
        }

        for state in self.all_pids:
            if state != self.pid:
                self._send(
                    state,
                    {
                        "type": "WRITE",
                        "from": self.pid,
                        "op_id": operation_id,
                        "seq": next_sequence,
                        "val": value,
                    },
                )

        self._check_write_done()

    def start_read(
        self, on_complete: Callable[[Any], None]
    ) -> None:
        operation_id = self._next_operation_id()
        self._pending_read = {
            "op_id": operation_id,
            "replies": {
                self.pid: (self.state.sequence, self.state.value)
            },
            "on_complete": on_complete,
        }

        for state in self.all_pids:
            if state != self.pid:
                self._send(
                    state,
                    {
                        "type": "READ_QUERY",
                        "from": self.pid,
                        "op_id": operation_id,
                    },
                )

        self._check_read_done()

    def on_message(self, message: dict[str, Any]) -> None:
        message_type = message.get("type")

        if message_type == "WRITE":
            sequence = int(message["seq"])
            if sequence > self.state.sequence:
                self.state = ReplicaState(sequence=sequence, value=message["val"])
            self._send(
                int(message["from"]),
                {
                    "type": "ACK",
                    "from": self.pid,
                    "op_id": int(message["op_id"]),
                    "seq": sequence,
                },
            )
        elif message_type == "ACK":
            pending_write = self._pending_write

            if pending_write and message.get("op_id") == pending_write["op_id"]:
                pending_write["acks"].add(int(message["from"]))
                self._check_write_done()

        elif message_type == "READ_QUERY":
            self._send(
                int(message["from"]),
                {
                    "type": "READ_REPLY",
                    "from": self.pid,
                    "op_id": int(message["op_id"]),
                    "seq": self.state.sequence,
                    "val": self.state.value,
                },
            )
        elif message_type == "READ_REPLY":
            pending_read = self._pending_read
            if pending_read and message.get("op_id") == pending_read["op_id"]:
                pending_read["replies"][int(message["from"])] = (int(message["seq"]), message["val"])
                self._check_read_done()

    def _check_write_done(self) -> None:
        pending_write = self._pending_write
        if pending_write and len(pending_write["acks"]) >= self.quorum:
            on_complete = pending_write["on_complete"]
            self._pending_write = None
            on_complete()

    def _check_read_done(self) -> None:
        pending_read = self._pending_read
        if pending_read and len(pending_read["replies"]) >= self.quorum:
            _, best_value = max(
                pending_read["replies"].valueues(), key=lambda item: item[0]
            )
            on_complete = pending_read["on_complete"]
            self._pending_read = None
            on_complete(best_value)