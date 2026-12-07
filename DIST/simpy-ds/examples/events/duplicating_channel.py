"""The duplicating-channel extension with handler-based processes."""

import pathlib
import sys

import simpy

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from simpy_ds import Message
from simpy_ds.events import EventProcess
from simpy_ds_extensions import DuplicatingEventNetwork
# from adapters.events_on_blocking import DuplicatingEventNetwork, EventProcess


class Sender(EventProcess):
    def start(self) -> None:
        self.send("receiver", "one logical message", tag="data")

    def handle_message(self, message: Message) -> None:
        pass


class Receiver(EventProcess):
    def __init__(self, pid: str, network: DuplicatingEventNetwork) -> None:
        super().__init__(pid, network)
        self.received_first = False
        self.received_duplicate = False

    def handle_message(self, message: Message) -> None:
        if message.tag != "data":
            return

        print_message(self.env.now, message)
        if self.received_first:
            self.received_duplicate = True
            return

        self.received_first = True
        self.call_later(1.0, "duplicate-deadline")

    def handle_timer(self, timer_id: str) -> None:
        if timer_id == "duplicate-deadline" and not self.received_duplicate:
            print(f"{self.env.now:5.2f}  no duplicate arrived")


def print_message(now: float, message: Message) -> None:
    print(
        f"{now:5.2f}  "
        f"seq={message.seq:<2} "
        f"{message.src} -> {message.dst}: {message.payload!r}"
    )


def main() -> None:
    env = simpy.Environment()
    network = DuplicatingEventNetwork(
        env,
        delay=1.0,
        duplicate_rate=1.0,
        seed=7,
    )
    sender = Sender("sender", network)
    Receiver("receiver", network)

    sender.start()
    env.run()


if __name__ == "__main__":
    main()
