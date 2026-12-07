from __future__ import annotations

import pathlib
import sys

import simpy
from simpy_ds.blocking import Network
from simpy_ds.schedule import load_delay_schedule
from simpy_ds.trace import OutputTrace, TraceOperation, load_trace_from_command_line

from regular_blocking import SWMRRegularBlocking

DEFAULT_TRACE = pathlib.Path(__file__).resolve().parent / "test_regular.trace"
DEFAULT_OUTPUT = pathlib.Path(__file__).resolve().parent / "regular-blocking-output.trace"


def run_process(
    env: simpy.Environment,
    proc: SWMRRegularBlocking,
    ops: list[TraceOperation],
    output: OutputTrace,
):
    for delay, op, arg in ops:
        if delay > 0:
            yield env.timeout(delay)

        if op == "END":
            break

        if op == "WRITE":
            value = int(arg) if arg is not None else -1
            output.record(proc.pid, "INVOKE write", value)
            yield env.process(proc.write(value))
            output.record(proc.pid, "COMPLETE write", value)

        elif op == "READ":
            output.record(proc.pid, "INVOKE read")
            value = yield env.process(proc.read())
            output.record(proc.pid, "COMPLETE read", value)


def main() -> None:
    traces, output_path = load_trace_from_command_line(
        str(DEFAULT_OUTPUT),
        str(DEFAULT_TRACE),
    )

    all_pids: list[int] = sorted(int(pid) for pid in traces.keys())
    writer_id: int = all_pids[0]

    env = simpy.Environment()
    schedule_path = sys.argv[3] if len(sys.argv) > 3 else None
    
    a= load_delay_schedule(schedule_path)

    network = Network(env, delay=a)
    output = OutputTrace(env)

    processes: dict[int, SWMRRegularBlocking] = {}
    for pid in all_pids:
        proc = SWMRRegularBlocking(
            process_id=pid,
            network=network,
            writer_id=writer_id,
            all_pids=all_pids,
            init_val=0,
        )
        processes[pid] = proc
        env.process(proc.run())

    for raw_pid, ops in traces.items():
        pid = int(raw_pid)
        env.process(run_process(env, processes[pid], ops, output))

    env.run()
    output.write_to(output_path)
    print(pathlib.Path(output_path).read_text())


if __name__ == "__main__":
    main()