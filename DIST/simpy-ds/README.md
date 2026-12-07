# SimPy DS

`simpy-ds` is a small teaching-oriented layer for writing distributed-system
simulations on top of SimPy's event-based core.

It is intentionally thin: SimPy still provides the scheduler, simulated time,
timeouts, events, and process execution. This package adds a small message
passing API that looks closer to distributed-algorithm pseudocode.

```python
yield network.send("p0", "p1", {"round": 1}, tag="vote")
message = yield network.recv("p1")
```

## License

Copyright © 2026 Inria. Author: Davide Frey.

SimPy-DS is licensed under the GNU Lesser General Public License,
version 3.0 or later. See [LICENSE](LICENSE).

## Why SimPy?

SimPy is a process-based discrete-event simulator. A distributed process can be
written as a Python generator, and `yield` marks points where it waits for an
event: a timeout, a message delivery, or a condition over several events.

This makes it a good substrate for algorithms with:

- asynchronous message delivery
- timers and timeouts
- controlled delays
- optional message loss
- simple crash-stop or omission faults
- deterministic replay with a random seed

## Layout

```text
simpy-ds/
  README.md
  requirements.txt
  src/simpy_ds/
    __init__.py
    blocking/
      network.py
      process.py
    events/
      network.py
      process.py
    message.py
    schedule.py
    trace.py
  src/simpy_ds_extensions/
    __init__.py
    duplicating.py
  examples/
    adapters/
      blocking_on_events.py
      events_on_blocking.py
    blocking/
      bracha_double_echo.py
      ping_pong.py
      broadcast_delivery.py
      broadcast_delivery_2.py
      duplicating_channel.py
      trace_ping_pong.py
    events/
      bracha_double_echo.py
      ping_pong.py
      broadcast_delivery.py
      duplicating_channel.py
      trace_ping_pong.py
    traces/
      ping_pong.trace
      ping_pong_delays.network.trace
```

## Install

From this folder:

```bash
python -m pip install -r requirements.txt
```

To run the examples from a local checkout, install the project in editable
mode:

```bash
python -m pip install -e .
```

## Two Programming Models

The library has two separate sub-libraries:

- `simpy_ds.blocking`: mailbox-based processes that wait with `yield recv()`.
- `simpy_ds.events`: handler-based processes. `EventNetwork` delivers each
  message directly to the one registered `EventProcess` handler for its
  destination. It has no inboxes and no `recv()` operation.

The corresponding examples for both styles are under `examples/blocking/` and
`examples/events/`.

## Trace Support

`simpy_ds.trace` reads per-process operation traces and writes globally ordered
simulation traces. It does not assign meaning to operation names. The
trace-driven ping-pong examples show how to use it with both programming
models; protocol-specific validation stays in the application.

`simpy_ds.schedule` loads protocol-neutral deterministic delay schedules. A
schedule has one default delay and optional rules containing a send time, a
source, one or more destinations, and a delay:

```text
# SENT_AT SOURCE DESTINATIONS DELAY
default 1
1 p0 p1 3
2 p1 p0,p2 4
```

Use `*` to match any send time, source, or destination. The first matching
rule wins. The trace-driven ping-pong examples can be run with no arguments,
with an operation trace and output path, or with those two paths followed by a
network trace.

Run without arguments to use the bundled operation trace and the default
output path:

```bash
python examples/blocking/trace_ping_pong.py
python examples/events/trace_ping_pong.py
```

Pass an operation trace and an output path to choose both explicitly:

```bash
python examples/blocking/trace_ping_pong.py \
  examples/traces/ping_pong.trace /tmp/ping-pong.trace
python examples/events/trace_ping_pong.py \
  examples/traces/ping_pong.trace /tmp/ping-pong.trace
```

Pass a network trace as the third argument to use its deterministic delay
schedule:

```bash
python examples/blocking/trace_ping_pong.py \
  examples/traces/ping_pong.trace /tmp/ping-pong.trace \
  examples/traces/ping_pong_delays.network.trace
python examples/events/trace_ping_pong.py \
  examples/traces/ping_pong.trace /tmp/ping-pong.trace \
  examples/traces/ping_pong_delays.network.trace
```

## Blocking-Style Examples

```bash
python examples/blocking/ping_pong.py
python examples/blocking/broadcast_delivery.py
python examples/blocking/duplicating_channel.py
python examples/blocking/trace_ping_pong.py
python examples/blocking/trace_ping_pong.py \
  examples/traces/ping_pong.trace /tmp/ping-pong.trace
python examples/blocking/trace_ping_pong.py \
  examples/traces/ping_pong.trace /tmp/ping-pong.trace \
  examples/traces/ping_pong_delays.network.trace
```

If `yield` or `lambda` are unfamiliar, see
[`docs/python-yield-and-lambda.md`](docs/python-yield-and-lambda.md).

## Event-Driven Examples

```bash
python examples/events/ping_pong.py
python examples/events/broadcast_delivery.py
python examples/events/duplicating_channel.py
python examples/events/bracha_double_echo.py
python examples/events/trace_ping_pong.py
python examples/events/trace_ping_pong.py \
  examples/traces/ping_pong.trace /tmp/ping-pong.trace
python examples/events/trace_ping_pong.py \
  examples/traces/ping_pong.trace /tmp/ping-pong.trace \
  examples/traces/ping_pong_delays.network.trace
```

## Layered Interface Samples

The modules in `examples/adapters/` show how one programming model can be
layered over the other:

- `blocking_on_events.py` provides a blocking `Network` and `Process` over the
  handler-based implementation.
- `events_on_blocking.py` provides an `EventNetwork` and `EventProcess` over
  the mailbox-based implementation.

Every ordinary example keeps its native import active and includes a commented
alternative import from the corresponding adapter. Uncomment that line and
comment the native import to run the same application over the layered API.

## Run Tests

The tests use Python's built-in `unittest` module:

```bash
python -m unittest discover -s tests -v
```

## Blocking API

Create an environment and network:

```python
import simpy
from simpy_ds.blocking import Network

env = simpy.Environment()
network = Network(env, nodes=["p0", "p1", "p2"], delay=1.0)
```

Send a message:

```python
yield network.send("p0", "p1", "hello", tag="greeting")
```

Receive the next message:

```python
message = yield network.recv("p1")
```

Receive only messages matching a predicate:

```python
message = yield network.recv("p1", lambda m: m.tag == "ack")
```

Broadcast:

```python
yield network.broadcast("p0", ["p1", "p2"], "value", tag="proposal")
```

This is a network-level convenience method, not a reliable-broadcast protocol.
It schedules one send per destination. If the network is configured with
message loss, some destinations may never receive the payload. A real reliable
broadcast algorithm should be written as a process-level protocol on top of
`send`, `recv`, and `broadcast`, with explicit validity, agreement, and
integrity properties.

The base network can be configured as lossless by leaving `drop_rate=0.0`, or
as lossy by setting `drop_rate` above zero. It does not duplicate messages.

## Event-Driven API

The event-driven API has no inboxes and no `recv()` operation. Each process
implements `handle_message`. When a message is delivered, the network calls
that method at the delivery time. Handler methods are ordinary functions: they
run to completion and must not `yield`.

Create an environment, a network, and processes:

```python
import simpy
from simpy_ds import Message
from simpy_ds.events import EventNetwork, EventProcess


class Node(EventProcess):
    def handle_message(self, message: Message) -> None:
        print(message.payload)


env = simpy.Environment()
network = EventNetwork(env, delay=1.0)
p0 = Node("p0", network)
Node("p1", network)
```

Schedule a message delivery. Unlike the blocking API, do not `yield` the
result:

```python
p0.send("p1", "hello", tag="greeting")
env.run()
```

Broadcast from an event-driven process in the same way:

```python
p0.broadcast("value", tag="proposal")
```

Schedule a timer with `call_later`. The process handles it by implementing
`handle_timer`:

```python
class RetryingNode(EventProcess):
    def handle_message(self, message: Message) -> None:
        pass

    def handle_timer(self, timer_id: str) -> None:
        if timer_id == "retry":
            self.send("p1", "try again")


p2 = RetryingNode("p2", network)
p2.call_later(5, "retry")
```

As with the blocking API, leaving `drop_rate=0.0` configures lossless links;
setting it above zero configures message loss. The base event network does not
duplicate messages.

## Optional Extensions

The optional network variants live in `simpy_ds_extensions`. The current
duplicating variants support both network APIs.

For example, `DuplicatingNetwork` extends the blocking network with possible
duplicate delivery. `DuplicatingEventNetwork` provides the matching
handler-based variant.

```python
from simpy_ds_extensions import DuplicatingNetwork

network = DuplicatingNetwork(
    env,
    nodes=["p0", "p1"],
    delay=1.0,
    duplicate_rate=0.1,
)
```

Use this only when you explicitly want to model a channel that may deliver a
second copy of an already delivered message.

Add a timeout:

```python
received = network.recv("p1")
timeout = env.timeout(5)
result = yield received | timeout

if received in result:
    message = result[received]
else:
    print("timed out")
```

## Scope

This is a starting point, not a full distributed-systems framework. The current
library models processes and message passing. Natural next additions are FIFO
links, partitions, crash-stop nodes, Byzantine nodes, vector clocks, and trace
export for visualization.

## Development note

This project was developed by Davide Frey with assistance from AI-based
programming tools. All design decisions, review, and responsibility for the
released code remain with the project maintainers.
