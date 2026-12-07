"""Optional duplicating channels for handler-based processes."""

from simpy_ds._network import DuplicatingMixin
from simpy_ds.events import EventNetwork


class DuplicatingEventNetwork(DuplicatingMixin, EventNetwork):
    """An event network that may call a destination handler twice.

    The duplicate is delivered immediately after the original, at the same
    simulated time.
    """
