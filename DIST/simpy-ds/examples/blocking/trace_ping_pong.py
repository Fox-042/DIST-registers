"""A trace-driven ping-pong example using blocking receives.

    python -m pip install simpy-ds
    python examples/blocking/trace_ping_pong.py
    python examples/blocking/trace_ping_pong.py \
        examples/traces/ping_pong.trace /tmp/ping-pong.trace
    python examples/blocking/trace_ping_pong.py \
        examples/traces/ping_pong.trace /tmp/ping-pong.trace \
        examples/traces/ping_pong_delays.network.trace
"""

from __future__ import annotations

import pathlib
import sys
from typing import Any

import simpy

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from simpy_ds.blocking import Network, Process
# from adapters.blocking_on_events import Network, Process
from simpy_ds.schedule import load_delay_schedule
from simpy_ds.trace import OutputTrace, TraceOperation, load_trace_from_command_line


PING = "PING"
PONG = "PONG"
RESPONDER_ID = "p1"


class PingPongProcess(Process):
    """A process that sends PINGs and replies to received PINGs with PONGs."""

    def __init__(
        self,
        pid: str,
        network: Network,
        output: OutputTrace,
    ) -> None:
        super().__init__(pid, network)
        self.output = output
        self.next_ping_number = 0

    def run(self):
        """Receive PINGs while leaving PONGs for local ping operations."""
        while True:
            message = yield self.recv(lambda message: message.tag == PING)
            request_id, value = message.payload
            self.output.record(self.pid, "PONG reply", value)
            self.send(message.src, (request_id, value), tag=PONG)

    def ping(self, value: Any):
        self.next_ping_number += 1
        request_id = (self.pid, self.next_ping_number)
        self.send(RESPONDER_ID, (request_id, value), tag=PING)
        yield self.recv(
            lambda message: (
                message.tag == PONG and message.payload[0] == request_id
            )
        )


def run_trace(
    env: simpy.Environment,
    processes: dict[str, PingPongProcess],
    traces: dict[str, list[TraceOperation]],
    output: OutputTrace,
) -> None:
    """Run every PING invocation after its process's preceding operation ends."""

    def run_process(pid: str, trace: list[TraceOperation]):
        process = processes[pid]
        for delay, operation, value in trace:
            if operation != PING or value is None:
                raise ValueError("ping-pong traces contain only PING operations with values")
            yield env.timeout(delay)
            output.record(pid, "PING invocation", value)
            yield env.process(process.ping(value))
            output.record(pid, "PING end")

    for pid, trace in traces.items():
        env.process(run_process(pid, trace))


def main() -> None:
    traces, output_path = load_trace_from_command_line(
        "ping-pong-blocking-output.trace",
        ROOT / "examples" / "traces" / "ping_pong.trace",
    )
    if RESPONDER_ID not in traces:
        raise ValueError(f"trace has no ping-pong responder section: {RESPONDER_ID!r}")

    env = simpy.Environment()
    schedule_path = sys.argv[3] if len(sys.argv) > 3 else None
    network = Network(env, delay=load_delay_schedule(schedule_path))
    output = OutputTrace(env)
    processes = {
        pid: PingPongProcess(pid, network, output) for pid in traces
    }
    for process in processes.values():
        env.process(process.run())

    run_trace(env, processes, traces, output)
    env.run()
    output.write_to(output_path)


if __name__ == "__main__":
    main()
