from __future__ import annotations

import pathlib
import sys
from typing import Any

import simpy
from simpy_ds import Message
from simpy_ds.events import EventNetwork, EventProcess
from simpy_ds.schedule import load_delay_schedule
from simpy_ds.trace import OutputTrace, TraceOperation, load_trace_from_command_line

from atomic_events import SWMRAtomicEvents
from regular_events import SWMRRegularEvents

DEFAULT_TRACE = pathlib.Path(__file__).resolve().parent / "exemple.trace"
DEFAULT_REGULAR_OUTPUT = pathlib.Path(__file__).resolve().parent / "example_out.trace"
DEFAULT_ATOMIC_OUTPUT = pathlib.Path(__file__).resolve().parent / "example_out.trace"
Register = SWMRAtomicEvents | SWMRRegularEvents


class RegisterEventProcess(EventProcess):
    def __init__(
        self,
        pid: str,
        network: EventNetwork,
        register_class: type[SWMRAtomicEvents] | type[SWMRRegularEvents],
        writer_id: str,
        all_pids: list[str],
    ) -> None:
        super().__init__(pid, network)
        self.register = register_class(
            self._send_payload, pid, writer_id, all_pids, init_value=0
        )

    def _send_payload(self, destination: str, payload: dict[str, Any]) -> None:
        self.send(destination, payload, tag=payload["type"])

    def handle_message(self, message: Message) -> None:
        self.register.on_message(message.payload)


def run_traces(
    env: simpy.Environment,
    registers: dict[str, Register],
    traces: dict[str, list[TraceOperation]],
    output: OutputTrace,
) -> None:
    def schedule_next(pid: str, ops: list[TraceOperation], index: int) -> None:
        if index >= len(ops):
            return

        delay, operation, argument = ops[index]
        if operation == "END":
            return

        timer = env.timeout(delay)
        timer.callbacks.append(
            lambda _event: invoke(pid, ops, index, operation, argument)
        )

    def invoke(
        pid: str,
        ops: list[TraceOperation],
        index: int,
        operation: str,
        argument: str | None,
    ) -> None:
        register = registers[pid]

        if operation == "WRITE":
            value = int(argument) if argument is not None else None
            output.record(pid, "INVOKE write", value)

            def write_complete() -> None:
                output.record(pid, "COMPLETE write", value)
                schedule_next(pid, ops, index + 1)

            register.start_write(value, write_complete)
        elif operation == "READ":
            output.record(pid, "INVOKE read")

            def read_complete(value: Any) -> None:
                output.record(pid, "COMPLETE read", value)
                schedule_next(pid, ops, index + 1)

            register.start_read(read_complete)
        else:
            raise ValueError(f"unsupported trace operation: {operation}")

    for pid, ops in traces.items():
        schedule_next(pid, ops, 0)


def main() -> None:
    mode = sys.argv[4] if len(sys.argv) > 4 else "regular"
    if mode not in {"regular", "atomic"}:
        raise ValueError("register mode must be 'regular' or 'atomic'")

    register_class = (
        SWMRAtomicEvents if mode == "atomic" else SWMRRegularEvents
    )
    default_output = DEFAULT_ATOMIC_OUTPUT if mode == "atomic" else DEFAULT_REGULAR_OUTPUT
    traces, output_path = load_trace_from_command_line(
        str(default_output),
        str(DEFAULT_TRACE),
    )

    env = simpy.Environment()
    schedule_path = sys.argv[3] if len(sys.argv) > 3 else None
    network = EventNetwork(env, delay=load_delay_schedule(schedule_path))
    output = OutputTrace(env)
    all_pids = sorted(traces)
    writer_id = all_pids[0]

    registers: dict[str, Register] = {}
    for pid in all_pids:
        process = RegisterEventProcess(
            pid, network, register_class, writer_id, all_pids
        )
        registers[pid] = process.register

    run_traces(env, registers, traces, output)
    env.run()
    output.write_to(output_path)
    print(pathlib.Path(output_path).read_text())


if __name__ == "__main__":
    main()
