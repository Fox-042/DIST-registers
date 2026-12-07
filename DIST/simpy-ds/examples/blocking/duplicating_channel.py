"""Show the optional duplicating-network extension."""

import pathlib
import sys

import simpy

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from simpy_ds.blocking import Process
from simpy_ds_extensions import DuplicatingNetwork
# from adapters.blocking_on_events import DuplicatingNetwork, Process


def sender(process: Process):
    yield process.send("receiver", "one logical message", tag="data")


def receiver(process: Process):
    first = yield process.recv_tag("data")
    print_message(process.env.now, first)

    second = process.recv_tag("data")
    timeout = process.timeout(1)
    result = yield second | timeout

    if second in result:
        print_message(process.env.now, result[second])
    else:
        print(f"{process.env.now:5.2f}  no duplicate arrived")


def print_message(now, message):
    print(
        f"{now:5.2f}  "
        f"seq={message.seq:<2} "
        f"{message.src} -> {message.dst}: {message.payload!r}"
    )


def main():
    env = simpy.Environment()
    network = DuplicatingNetwork(
        env,
        nodes=["sender", "receiver"],
        delay=1.0,
        duplicate_rate=1.0,
        seed=7,
    )

    env.process(sender(Process("sender", network)))
    env.process(receiver(Process("receiver", network)))
    env.run()


if __name__ == "__main__":
    main()

