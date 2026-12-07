"""Internal shared mechanics for the two network programming models."""

from __future__ import annotations

import random
from collections.abc import Callable, Iterable
from typing import Any

import simpy

from .message import Message

Delay = float | Callable[[Message], float]


class _NetworkBase:
    """Shared asynchronous-link behaviour.

    Subclasses choose how a delivered message reaches its destination by
    implementing :meth:`_deliver_locally`.
    """

    def __init__(
        self,
        env: simpy.Environment,
        *,
        delay: Delay = 1.0,
        drop_rate: float = 0.0,
        seed: int | None = None,
    ) -> None:
        self.env = env
        self.delay = delay
        self.drop_rate = self._check_probability("drop_rate", drop_rate)
        self.random = random.Random(seed)
        self.trace: list[dict[str, Any]] = []
        self._next_seq = 1

    def send(
        self,
        src: str,
        dst: str,
        payload: Any = None,
        *,
        tag: str = "message",
    ) -> simpy.Event:
        """Schedule one message delivery."""
        self._require_node(src)
        self._require_node(dst)
        message = Message(
            src=src,
            dst=dst,
            payload=payload,
            tag=tag,
            sent_at=self.env.now,
            seq=self._take_seq(),
        )
        self._record("send", message)
        return self._schedule_delivery(message)

    def broadcast(
        self,
        src: str,
        dsts: Iterable[str] | None = None,
        payload: Any = None,
        *,
        tag: str = "message",
        include_self: bool = False,
    ) -> simpy.AllOf:
        """Send the same payload to several destinations."""
        self._require_node(src)
        destinations = self._broadcast_destinations(src, dsts, include_self)
        sends = [self.send(src, dst, payload, tag=tag) for dst in destinations]
        return self.env.all_of(sends)

    def _schedule_delivery(self, message: Message) -> simpy.Event:
        if self.random.random() < self.drop_rate:
            self._record("drop", message)
            return self.env.event().succeed()

        delivery = self.env.timeout(self._delay_for(message))
        delivery.callbacks.append(lambda _event: self._finish_delivery(message))
        return delivery

    def _finish_delivery(self, message: Message) -> None:
        delivered = message.delivered_at(self.env.now)
        self._record("deliver", delivered)
        self._deliver_locally(delivered)
        self._after_delivery(delivered)

    def _deliver_locally(self, message: Message) -> None:
        raise NotImplementedError

    def _after_delivery(self, message: Message) -> None:
        """Extension hook called once after normal local delivery."""
        pass

    def _broadcast_destinations(
        self,
        src: str,
        dsts: Iterable[str] | None,
        include_self: bool,
    ) -> list[str]:
        destinations = list(self.nodes if dsts is None else dsts)
        for dst in destinations:
            self._require_node(dst)
        if include_self:
            return destinations
        return [dst for dst in destinations if dst != src]

    def _delay_for(self, message: Message) -> float:
        delay = self.delay(message) if callable(self.delay) else self.delay
        if delay < 0:
            raise ValueError("network delay must be non-negative")
        return delay

    def _take_seq(self) -> int:
        seq = self._next_seq
        self._next_seq += 1
        return seq

    def _record(self, event: str, message: Message) -> None:
        self.trace.append(
            {
                "time": self.env.now,
                "event": event,
                "seq": message.seq,
                "src": message.src,
                "dst": message.dst,
                "tag": message.tag,
                "payload": message.payload,
            }
        )

    @staticmethod
    def _check_probability(name: str, value: float) -> float:
        if not 0.0 <= value <= 1.0:
            raise ValueError(f"{name} must be between 0 and 1")
        return value


class DuplicatingMixin:
    """Add an optional second local delivery after the original one."""

    def __init__(self, *args, duplicate_rate: float = 0.0, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.duplicate_rate = self._check_probability(
            "duplicate_rate",
            duplicate_rate,
        )

    def _after_delivery(self, message: Message) -> None:
        super()._after_delivery(message)
        if self.random.random() >= self.duplicate_rate:
            return
        duplicate = Message(
            src=message.src,
            dst=message.dst,
            payload=message.payload,
            tag=message.tag,
            sent_at=message.sent_at,
            deliver_at=self.env.now,
            seq=self._take_seq(),
        )
        self._record("duplicate", duplicate)
        self._deliver_locally(duplicate)
