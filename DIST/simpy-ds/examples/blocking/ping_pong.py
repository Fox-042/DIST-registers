import pathlib
import sys

import simpy

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from simpy_ds.blocking import Network, Process
# from adapters.blocking_on_events import Network, Process


def alice(process: Process):
    for n in range(1, 4):
        yield process.send("bob", {"n": n}, tag="ping")
        reply = yield process.recv_tag("pong")
        print_message(process.env.now, reply)

    yield process.send("bob", {"received": 3}, tag="done")


def bob(process: Process):
    while True:
        message = yield process.recv()
        print_message(process.env.now, message)

        if message.tag == "done":
            break

        yield process.send(message.src, message.payload, tag="pong")


def print_message(now, message):
    print(
        f"{now:5.2f}  "
        f"{message.src:<5} -> {message.dst:<5}  "
        f"{message.tag:<5}  {message.payload}"
    )


def main():
    env = simpy.Environment()
    network = Network(env, nodes=["alice", "bob"], delay=1.0)

    env.process(alice(Process("alice", network)))
    env.process(bob(Process("bob", network)))
    env.run()


if __name__ == "__main__":
    main()

