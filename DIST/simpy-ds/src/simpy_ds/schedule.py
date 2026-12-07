"""Load deterministic, protocol-neutral network-delay schedules."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from .message import Message


@dataclass(frozen=True)
class DelayRule:
    """One delay rule matched by send time, source, and destination."""

    sent_at: float | None
    src: str | None
    destinations: frozenset[str] | None
    delay: float

    def matches(self, message: Message) -> bool:
        return (
            (self.sent_at is None or message.sent_at == self.sent_at)
            and (self.src is None or message.src == self.src)
            and (self.destinations is None or message.dst in self.destinations)
        )


def load_delay_schedule(path: str | Path | None = None):
    """Return a message-delay function loaded from a simple text schedule.

    A schedule has one ``default DELAY`` line followed by optional rules:

    ``SENT_AT SOURCE DESTINATIONS DELAY``

    ``*`` matches any send time, source, or destination. Destinations may be a
    comma-separated list. The first matching rule wins.
    """
    if path is None:
        return 1.0

    default_delay: float | None = None
    rules: list[DelayRule] = []
    for line_number, raw_line in enumerate(
        Path(path).read_text().splitlines(), start=1
    ):
        fields = raw_line.split("#", maxsplit=1)[0].split()
        if not fields:
            continue
        if fields[0] == "default" and len(fields) == 2:
            if default_delay is not None:
                raise ValueError(f"line {line_number}: repeated default delay")
            default_delay = _delay(fields[1], line_number)
            continue
        if len(fields) != 4:
            raise ValueError(
                f"line {line_number}: expected SENT_AT SOURCE DESTINATIONS DELAY"
            )
        sent_at, src, destinations, delay = fields
        rules.append(
            DelayRule(
                sent_at=None if sent_at == "*" else float(sent_at),
                src=None if src == "*" else src,
                destinations=(
                    None
                    if destinations == "*"
                    else frozenset(destinations.split(","))
                ),
                delay=_delay(delay, line_number),
            )
        )

    if default_delay is None:
        raise ValueError("delay schedule must contain: default DELAY")

    def delay_for(message: Message) -> float:
        for rule in rules:
            if rule.matches(message):
                return rule.delay
        return default_delay

    return delay_for


def _delay(text: str, line_number: int) -> float:
    delay = float(text)
    if delay < 0:
        raise ValueError(f"line {line_number}: delay must be non-negative")
    return delay
