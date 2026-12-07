from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable


@dataclass
class ReplicaState:
    sequence: int = 0
    value: Any = None


class SWMRAtomicEvents:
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
            "phase": "query",
            "op_id": operation_id,
            "replies": {
                self.pid: (self.state.sequence, self.state.value)
            },
            "best_sequence": self.state.sequence,
            "best_value": self.state.value,
            "wb_op_id": None,
            "wb_acks": set(),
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

        self._check_read_progress()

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
            if pending_read and pending_read["phase"] == "query" and message.get("op_id") == pending_read["op_id"]:
                pending_read["replies"][int(message["from"])] = (int(message["seq"]), message["val"])
                self._check_read_progress()
        elif message_type == "WRITE_BACK":
            sequence = int(message["seq"])
            if sequence > self.state.sequence:
                self.state = ReplicaState(sequence=sequence, value=message["val"])
            self._send(
                int(message["from"]),
                {
                    "type": "WB_ACK",
                    "from": self.pid,
                    "op_id": int(message["op_id"]),
                    "seq": sequence,
                },
            )
        elif message_type == "WB_ACK":
            pending_read = self._pending_read
            if pending_read and pending_read["phase"] == "write_back" and message.get("op_id") == pending_read["wb_op_id"]:
                pr["wb_acks"].add(int(message["from"]))
                self._check_read_progress()

    def _check_write_done(self) -> None:
        pending_write = self._pending_write
        if pending_write and len(pending_write["acks"]) >= self.quorum:
            on_complete = pending_write["on_complete"]
            self._pending_write = None
            on_complete()

    def _check_read_progress(self) -> None:
        pending_read = self._pending_read
        if not pending_read:
            return

        if pending_read["phase"] == "query" and len(pending_read["replies"]) >= self.quorum:
            best_sequence, best_value = max(pending_read["replies"].valueues(), key=lambda item: item[0]) # Take the valueue with the highest sequenceuence number
            pending_read["best_sequence"] = best_sequence
            pending_read["best_value"] = best_value
            pending_read["phase"] = "write_back"
            wb_id = self._next_operation_id()
            pending_read["wb_op_id"] = wb_id
            pending_read["wb_acks"] = {self.pid}

            if best_sequence > self.state.sequence:
                self.state = ReplicaState(sequence=best_sequence, value=best_value)

            for peer in self.all_pids:
                if peer != self.pid:
                    self._send(
                        peer,
                        {
                            "type": "WRITE_BACK",
                            "from": self.pid,
                            "op_id": wb_id,
                            "seq": best_sequence,
                            "val": best_value,
                        },
                    )
            self._check_read_progress() # Check if the read can be completed immediately if the quorum is already satisfied

        elif pending_read["phase"] == "write_back" and len(pending_read["wb_acks"]) >= self.quorum:
            value = pending_read["best_value"]
            on_complete = pending_read["on_complete"]
            self._pending_read = None
            on_complete(value)