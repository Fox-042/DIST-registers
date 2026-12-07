"""Base class for handler-based distributed processes."""

from __future__ import annotations

from typing import Any

import simpy

from ..message import Message
from .network import EventNetwork


class EventProcess:
    """A distributed process driven by message and timer handlers.

    Subclasses implement :meth:`handle_message`. Handler methods are ordinary
    functions: they run to completion at one simulated time and must not yield.
    """

    def __init__(self, pid: str, network: EventNetwork) -> None:
        self.pid = pid
        self.network = network
        self.env = network.env
        self.network.register_handler(pid, self.handle_message)

    def send(
        self,
        dst: str,
        payload: Any = None,
        *,
        tag: str = "message",
    ):
        """Schedule one message delivery without waiting for it."""
        return self.network.send(self.pid, dst, payload, tag=tag)

    def broadcast(
        self,
        payload: Any = None,
        *,
        tag: str = "message",
        include_self: bool = False,
    ):
        """Schedule one delivery to each destination without waiting."""
        return self.network.broadcast(
            self.pid,
            payload=payload,
            tag=tag,
            include_self=include_self,
        )

    def call_later(self, delay: float, timer_id: Any) -> simpy.Event:
        """Schedule :meth:`handle_timer` after ``delay`` simulated time."""
        if delay < 0:
            raise ValueError("timer delay must be non-negative")
        timer = self.env.timeout(delay)
        timer.callbacks.append(lambda _event: self.handle_timer(timer_id))
        return timer

    def handle_message(self, message: Message) -> None:
        """Handle one delivered message.

        Subclasses must override this ordinary, non-generator method.
        """
        raise NotImplementedError

    def handle_timer(self, timer_id: Any) -> None:
        """Handle a timer scheduled with :meth:`call_later`."""
        raise NotImplementedError

