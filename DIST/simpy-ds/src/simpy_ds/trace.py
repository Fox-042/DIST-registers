"""Protocol-neutral input and output traces for the simulations."""

from __future__ import annotations

import json
import shlex
import sys
from pathlib import Path

import simpy


TraceOperation = tuple[float, str, str | None]


class OutputTrace:
    """Collect events in the order in which the simulator observes them."""

    def __init__(self, env: simpy.Environment) -> None:
        self.env = env
        self.lines: list[str] = []

    def record(self, pid: str, event: str, value: str | None = None) -> None:
        """Record one protocol-defined event, optionally with a value."""
        line = f"{self.env.now:.1f} {pid} {event}"
        if value is not None:
            line += f" {json.dumps(value)}"
        self.lines.append(line)

    def write_to(self, path: Path) -> None:
        path.write_text("\n".join(self.lines) + "\n")


def read_trace(path: Path) -> dict[str, list[TraceOperation]]:
    """Read the relative-delay invocation trace for every named process."""
    traces: dict[str, list[TraceOperation]] = {}
    current_process: str | None = None

    for line_number, raw_line in enumerate(path.read_text().splitlines(), start=1):
        line = raw_line.split("#", maxsplit=1)[0].strip()
        if not line:
            continue
        if line.startswith("[") and line.endswith("]"):
            current_process = line[1:-1]
            if not current_process:
                raise ValueError(f"line {line_number}: empty process identifier")
            if current_process in traces:
                raise ValueError(f"line {line_number}: repeated trace for {current_process!r}")
            traces[current_process] = []
            continue
        if current_process is None:
            raise ValueError(f"line {line_number}: operation has no process section")

        fields = shlex.split(line)
        if len(fields) < 2:
            raise ValueError(f"line {line_number}: expected delay and operation")
        delay = float(fields[0])
        operation = fields[1].upper()
        if delay < 0:
            raise ValueError(f"line {line_number}: delay must be non-negative")
        value = " ".join(fields[2:]) if len(fields) > 2 else None
        traces[current_process].append((delay, operation, value))

    if not traces:
        raise ValueError("trace contains no process sections")
    return traces


def load_trace_from_command_line(
    default_output_path: str,
    default_input_path: str | Path = "workload.trace",
) -> tuple[dict[str, list[TraceOperation]], Path]:
    """Load a syntactically valid trace selected by the command line."""
    input_path = (
        Path(sys.argv[1]) if len(sys.argv) > 1 else Path(default_input_path)
    )
    output_path = (
        Path(sys.argv[2]) if len(sys.argv) > 2 else Path(default_output_path)
    )
    traces = read_trace(input_path)
    return traces, output_path
