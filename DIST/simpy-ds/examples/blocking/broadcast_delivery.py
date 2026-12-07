"""Demonstrate one-to-many message delivery, not reliable broadcast."""

import pathlib
import sys

import simpy

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from simpy_ds.blocking import Network, Process
# from adapters.blocking_on_events import Network, Process


def broadcaster(process: Process):
    yield process.broadcast("lecture starts at 09:00", tag="announce")


def participant(process: Process):
    message = yield process.recv_tag("announce")
    print(
        f"{process.env.now:5.2f}  "
        f"{process.pid} received {message.payload!r} from {message.src}"
    )


def main():
    env = simpy.Environment()
    network = Network(
        env,
        nodes=["teacher", "p1", "p2", "p3"],
        delay=lambda message: 1.0 + 0.25 * int(message.dst[-1])
        if message.dst.startswith("p")
        else 1.0,
    )

    env.process(broadcaster(Process("teacher", network)))
    for pid in ["p1", "p2", "p3"]:
        env.process(participant(Process(pid, network)))

    env.run()


if __name__ == "__main__":
    main()
