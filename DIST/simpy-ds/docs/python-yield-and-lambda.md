# Python `yield` and `lambda` for SimPy DS

This page explains just enough Python `yield` and `lambda` to read the examples
in this repository.

## The Short Version

In normal Python, a function runs from top to bottom and returns once.

In SimPy, a simulated process is written as a Python generator function. A
generator can pause at `yield` and resume later. SimPy uses that pause/resume
behavior to model simulated time and events.

So this:

```python
yield process.send("bob", "hello", tag="ping")
```

means:

> Send a message, then pause this simulated process until the send event has
> happened.

And this:

```python
message = yield process.recv()
```

means:

> Pause this simulated process until a message is available, then store that
> message in the variable `message`.

## `yield` Without SimPy

A regular function returns one result:

```python
def numbers():
    return 1
```

A generator can produce several results over time:

```python
def numbers():
    yield 1
    yield 2
    yield 3
```

You can consume it like this:

```python
for n in numbers():
    print(n)
```

Output:

```text
1
2
3
```

The important idea is that `yield` pauses the function. The next time Python
asks for a value, the function continues after the previous `yield`.

## `yield` In SimPy

SimPy uses `yield` differently from a normal loop over values. In SimPy, a
process yields an event.

For example:

```python
def node(process):
    yield process.timeout(5)
    print("five units of simulated time passed")
```

This process pauses for five units of simulated time. It does not necessarily
wait for five real seconds. SimPy jumps from event to event.

Message receiving works the same way:

```python
def node(process):
    message = yield process.recv()
    print("received", message.payload)
```

The process sleeps until a message arrives in its inbox.

## Reading This Pattern

When you see:

```python
yield something
```

read it as:

> Wait until `something` happens.

When you see:

```python
value = yield something
```

read it as:

> Wait until `something` happens, then put its result in `value`.

## What Is A `lambda`?

A `lambda` is a small unnamed function.

This:

```python
lambda message: message.tag == "ack"
```

means:

> Given a message, return true if its tag is `"ack"`.

It is equivalent to writing:

```python
def is_ack(message):
    return message.tag == "ack"
```

The `lambda` form is shorter and useful when the function is only needed once.

## `lambda` In Receive Filters

The network inbox uses filters. This receives the next available message:

```python
message = yield process.recv()
```

This receives the next message whose tag is `"ack"`:

```python
message = yield process.recv(lambda message: message.tag == "ack")
```

The lambda is a predicate: a function that answers yes or no.

You can always avoid lambda by defining a named function:

```python
def is_ack(message):
    return message.tag == "ack"

message = yield process.recv(is_ack)
```

For teaching, named functions are often clearer. Lambdas are convenient, but
not required.

## A Small SimPy DS Example

```python
def alice(process):
    yield process.send("bob", "hello", tag="ping")
    reply = yield process.recv(lambda message: message.tag == "pong")
    print("Alice received", reply.payload)


def bob(process):
    message = yield process.recv(lambda message: message.tag == "ping")
    yield process.send(message.src, "hello back", tag="pong")
```

Read it as:

1. Alice sends Bob a `ping`.
2. Alice waits for a `pong`.
3. Bob waits for a `ping`.
4. Bob replies to the sender with a `pong`.

The code looks sequential, but SimPy schedules both processes through events.

## Practical Advice

- Use `yield` whenever a simulated process waits for time or communication.
- Use `message = yield ...` when the event produces a result.
- Use `lambda` only for tiny filters.
- Prefer a named `def` function when the condition needs a name or spans more
  than one expression.

## Good References

- Python tutorial: lambda expressions  
  <https://docs.python.org/3/tutorial/controlflow.html#lambda-expressions>

- Python HOWTO: generators  
  <https://docs.python.org/3/howto/functional.html#generators>

- Python language reference: yield expressions  
  <https://docs.python.org/3/reference/expressions.html#yield-expressions>

- SimPy documentation  
  <https://simpy.readthedocs.io/>

