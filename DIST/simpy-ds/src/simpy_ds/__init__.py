"""Teaching helpers for distributed-system simulations on top of SimPy.

Use :mod:`simpy_ds.blocking` for mailbox-based processes or
:mod:`simpy_ds.events` for handler-based processes.
"""

from .message import Message

__all__ = ["Message"]

