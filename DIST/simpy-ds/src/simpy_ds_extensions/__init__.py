"""Optional network models built on top of simpy_ds."""

from .duplicating import DuplicatingNetwork
from .duplicating_events import DuplicatingEventNetwork

__all__ = ["DuplicatingEventNetwork", "DuplicatingNetwork"]

