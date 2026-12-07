"""One-to-many message delivery with handler-based processes."""

import pathlib
import sys

import simpy

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

from simpy_ds import Message
from simpy_ds.events import EventNetwork, EventProcess
# from adapters.events_on_blocking import EventNetwork, EventProcess


class Broadcaster(EventProcess):
    def announce(self) -> None:
        self.broadcast("lecture starts at 09:00", tag="announce")

    def handle_message(self, message: Message) -> None:
        pass


class Participant(EventProcess):
    def handle_message(self, message: Message) -> None:
        if message.tag == "announce":
            print(
                f"{self.env.now:5.2f}  "
                f"{self.pid} received {message.payload!r} from {message.src}"
            )


def main() -> None:
    env = simpy.Environment()
    network = EventNetwork(
        env,
        delay=lambda message: 1.0 + 0.25 * int(message.dst[-1])
        if message.dst.startswith("p")
        else 1.0,
    )
    teacher = Broadcaster("teacher", network)
    for pid in ["p1", "p2", "p3"]:
        Participant(pid, network)

    teacher.announce()
    env.run()


if __name__ == "__main__":
    main()
