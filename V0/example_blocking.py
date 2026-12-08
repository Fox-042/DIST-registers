from __future__ import annotations

import pathlib
import sys

import simpy
from simpy_ds.blocking import Network
from simpy_ds.schedule import load_delay_schedule
from simpy_ds.trace import OutputTrace, TraceOperation, load_trace_from_command_line

from atomic_blocking import SWMRAtomicBlocking
from regular_blocking import SWMRRegularBlocking

DEFAULT_TRACE = pathlib.Path(__file__).resolve().parent / "exemple.trace"
DEFAULT_REGULAR_OUTPUT = pathlib.Path(__file__).resolve().parent / "example_out.trace"
DEFAULT_ATOMIC_OUTPUT = pathlib.Path(__file__).resolve().parent / "example_out.trace"
RegisterProcess = SWMRAtomicBlocking | SWMRRegularBlocking


def run_process(
    env: simpy.Environment,
    proc: RegisterProcess,
    ops: list[TraceOperation],
    output: OutputTrace,
):
    for delay, op, arg in ops:
        if delay > 0:
            yield env.timeout(delay)

        if op == "END":
            break

        if op == "WRITE":
            val = int(arg) if arg is not None else None
            output.record(proc.pid, "INVOKE write", val)
            yield env.process(proc.write(val))
            output.record(proc.pid, "COMPLETE write", val)

        elif op == "READ":
            output.record(proc.pid, "INVOKE read")
            val = yield env.process(proc.read())
            output.record(proc.pid, "COMPLETE read", val)


def main() -> None:
    mode = sys.argv[4] if len(sys.argv) > 4 else "regular"
    if mode not in {"regular", "atomic"}:
        raise ValueError("register mode must be 'regular' or 'atomic'")
    register_class = (
        SWMRAtomicBlocking if mode == "atomic" else SWMRRegularBlocking
    )
    default_output = DEFAULT_ATOMIC_OUTPUT if mode == "atomic" else DEFAULT_REGULAR_OUTPUT
    traces, output_path = load_trace_from_command_line(
        str(default_output),
        str(DEFAULT_TRACE),
    )

    all_pids: list[str] = sorted(traces.keys())
    writer_id: str = all_pids[0]

    env = simpy.Environment()
    schedule_path = sys.argv[3] if len(sys.argv) > 3 else None
    network = Network(env, delay=load_delay_schedule(schedule_path))
    output = OutputTrace(env)

    processes: dict[str, RegisterProcess] = {}
    for pid in all_pids:
        proc = register_class(pid, network, writer_id, all_pids, init_value=0)
        processes[pid] = proc
        env.process(proc.run())

    for pid, ops in traces.items():
        env.process(run_process(env, processes[pid], ops, output))

    env.run()
    output.write_to(output_path)
    print(pathlib.Path(output_path).read_text())


if __name__ == "__main__":
    main()