"""A handler-style API implemented on top of ``simpy_ds.blocking``.

Import ``EventNetwork`` and ``EventProcess`` from this module to run a
handler-based application over the mailbox-based network implementation.
"""

from typing import Any

import simpy

from simpy_ds import Message
from simpy_ds.blocking import Network as EventNetwork
from simpy_ds.blocking import Process
from simpy_ds_extensions import DuplicatingNetwork as DuplicatingEventNetwork


class EventProcess(Process):
    """Expose ``handle_message`` while dispatching from a blocking inbox."""

    def __init__(self, pid: str, network: EventNetwork) -> None:
        super().__init__(pid, network)
        self.env.process(self._dispatch())

    def call_later(self, delay: float, timer_id: Any) -> simpy.Event:
        if delay < 0:
            raise ValueError("timer delay must be non-negative")
        timer = self.env.timeout(delay)
        timer.callbacks.append(lambda _event: self.handle_timer(timer_id))
        return timer

    def handle_message(self, message: Message) -> None:
        raise NotImplementedError

    def handle_timer(self, timer_id: Any) -> None:
        raise NotImplementedError

    def _dispatch(self):
        while True:
            message = yield self.recv()
            self.handle_message(message)
