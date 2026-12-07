"""A trace-driven ping-pong example using message handlers.

    python -m pip install simpy-ds
    python examples/events/trace_ping_pong.py
    python examples/events/trace_ping_pong.py \
        examples/traces/ping_pong.trace /tmp/ping-pong.trace
    python examples/events/trace_ping_pong.py \
        examples/traces/ping_pong.trace /tmp/ping-pong.trace \
        examples/traces/ping_pong_delays.network.trace
"""

from __future__ import annotations

from collections.abc import Callable
import pathlib
import sys
from typing import Any

import simpy

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from simpy_ds import Message
from simpy_ds.events import EventNetwork, EventProcess
# from adapters.events_on_blocking import EventNetwork, EventProcess
from simpy_ds.schedule import load_delay_schedule
from simpy_ds.trace import OutputTrace, TraceOperation, load_trace_from_command_line


PING = "PING"
PONG = "PONG"
RESPONDER_ID = "p1"


class PingPongProcess(EventProcess):
    """A process that sends PINGs and replies to received PINGs with PONGs."""

    def __init__(
        self,
        pid: str,
        network: EventNetwork,
        output: OutputTrace,
    ) -> None:
        super().__init__(pid, network)
        self.output = output
        self.next_ping_number = 0
        self.pending: dict[tuple[str, int], Callable[[], None]] = {}

    def handle_message(self, message: Message) -> None:
        if message.tag == PING:
            request_id, value = message.payload
            self.output.record(self.pid, "PONG reply", value)
            self.send(message.src, (request_id, value), tag=PONG)
        elif message.tag == PONG:
            request_id, _value = message.payload
            on_complete = self.pending.pop(request_id, None)
            if on_complete is not None:
                on_complete()

    def ping(self, value: Any, on_complete: Callable[[], None]) -> None:
        self.next_ping_number += 1
        request_id = (self.pid, self.next_ping_number)
        self.pending[request_id] = on_complete
        self.send(RESPONDER_ID, (request_id, value), tag=PING)


def run_trace(
    env: simpy.Environment,
    processes: dict[str, PingPongProcess],
    traces: dict[str, list[TraceOperation]],
    output: OutputTrace,
) -> None:
    """Schedule each PING after the preceding local PING completes."""

    def schedule_ping(pid: str, trace: list[TraceOperation], index: int) -> None:
        if index == len(trace):
            return
        delay, operation, value = trace[index]
        if operation != PING or value is None:
            raise ValueError("ping-pong traces contain only PING operations with values")
        timer = env.timeout(delay)
        timer.callbacks.append(
            lambda _event: invoke_ping(pid, trace, index, value)
        )

    def invoke_ping(
        pid: str,
        trace: list[TraceOperation],
        index: int,
        value: str,
    ) -> None:
        output.record(pid, "PING invocation", value)

        def complete() -> None:
            output.record(pid, "PING end")
            schedule_ping(pid, trace, index + 1)

        processes[pid].ping(value, complete)

    for pid, trace in traces.items():
        schedule_ping(pid, trace, 0)


def main() -> None:
    traces, output_path = load_trace_from_command_line(
        "ping-pong-events-output.trace",
        ROOT / "examples" / "traces" / "ping_pong.trace",
    )
    if RESPONDER_ID not in traces:
        raise ValueError(f"trace has no ping-pong responder section: {RESPONDER_ID!r}")

    env = simpy.Environment()
    schedule_path = sys.argv[3] if len(sys.argv) > 3 else None
    network = EventNetwork(env, delay=load_delay_schedule(schedule_path))
    output = OutputTrace(env)
    processes = {
        pid: PingPongProcess(pid, network, output) for pid in traces
    }

    run_trace(env, processes, traces, output)
    env.run()
    output.write_to(output_path)


if __name__ == "__main__":
    main()
