from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable


@dataclass
class ReplicaState:
    sequence: int = 0
    value: Any = None


@dataclass
class PendingWrite:
    operation_id: int
    acknowledgements: set[str]
    on_complete: Callable[[], None]


@dataclass
class PendingRead:
    operation_id: int
    replies: dict[str, tuple[int, Any]]
    on_complete: Callable[[Any], None]


class SWMRRegularEvents:
    def __init__(
        self,
        send_function: Callable[[str, dict[str, Any]], None],
        process_id: str,
        writer_id: str,
        all_pids: list[str],
        init_value: Any = None,
    ) -> None:
        self._send = send_function
        self.pid = process_id
        self.writer_id = writer_id
        self.all_pids = all_pids
        self.quorum = len(all_pids) // 2 + 1
        self.state = ReplicaState(sequence=0, value=init_value)
        self._operation_counter = 0

        self._pending_write: PendingWrite | None = None
        self._pending_read: PendingRead | None = None

    def _next_operation_id(self) -> int:
        self._operation_counter += 1
        return self._operation_counter

    def start_write(self, value: Any, on_complete: Callable[[], None]) -> None:
        if self.pid != self.writer_id:
            on_complete()
            return

        next_sequence = self.state.sequence + 1
        self.state = ReplicaState(sequence=next_sequence, value=value)
        operation_id = self._next_operation_id()
        self._pending_write = PendingWrite(
            operation_id=operation_id,
            acknowledgements={self.pid},
            on_complete=on_complete,
        )

        for peer in self.all_pids:
            if peer != self.pid:
                self._send(
                    peer,
                    {
                        "type": "WRITE",
                        "sender": self.pid,
                        "operation_id": operation_id,
                        "sequence": next_sequence,
                        "value": value,
                    },
                )

        self._check_write_done()

    def start_read(self, on_complete: Callable[[Any], None]) -> None:
        operation_id = self._next_operation_id()
        self._pending_read = PendingRead(
            operation_id=operation_id,
            replies={self.pid: (self.state.sequence, self.state.value)},
            on_complete=on_complete,
        )

        for peer in self.all_pids:
            if peer != self.pid:
                self._send(
                    peer,
                    {
                        "type": "READ_QUERY",
                        "sender": self.pid,
                        "operation_id": operation_id,
                    },
                )

        self._check_read_done()

    def on_message(self, message: dict[str, Any]) -> None:
        message_type = message.get("type")
        sender = message.get("sender")
        operation_id = int(message.get("operation_id", -1))

        if message_type == "WRITE":
            sequence = int(message["sequence"])
            value = message["value"]
            if sequence > self.state.sequence:
                self.state = ReplicaState(sequence=sequence, value=value)
            self._send(
                sender,
                {
                    "type": "ACK",
                    "sender": self.pid,
                    "operation_id": operation_id,
                },
            )
        elif message_type == "ACK":
            pending_write = self._pending_write
            if pending_write and operation_id == pending_write.operation_id:
                pending_write.acknowledgements.add(sender)
                self._check_write_done()
        elif message_type == "READ_QUERY":
            self._send(
                sender,
                {
                    "type": "READ_REPLY",
                    "sender": self.pid,
                    "operation_id": operation_id,
                    "sequence": self.state.sequence,
                    "value": self.state.value,
                },
            )
        elif message_type == "READ_REPLY":
            pending_read = self._pending_read
            if pending_read and operation_id == pending_read.operation_id:
                pending_read.replies[sender] = (
                    int(message["sequence"]),
                    message["value"],
                )
                self._check_read_done()

    def _check_write_done(self) -> None:
        pending_write = self._pending_write
        if (
            pending_write
            and len(pending_write.acknowledgements) >= self.quorum
        ):
            on_complete = pending_write.on_complete
            self._pending_write = None
            on_complete()

    def _check_read_done(self) -> None:
        pending_read = self._pending_read
        if pending_read and len(pending_read.replies) >= self.quorum:
            _, latest_value = max(
                pending_read.replies.values(), key=lambda reply: reply[0]
            )
            on_complete = pending_read.on_complete
            self._pending_read = None
            on_complete(latest_value)
