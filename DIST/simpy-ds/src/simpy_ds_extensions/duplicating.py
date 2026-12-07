"""Optional duplicating channels for mailbox-based processes."""

from simpy_ds._network import DuplicatingMixin
from simpy_ds.blocking import Network


class DuplicatingNetwork(DuplicatingMixin, Network):
    """A blocking network that may deliver a second copy of a message.

    The duplicate is inserted immediately after the original, at the same
    simulated time.
    """
