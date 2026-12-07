"""Small behavior tests for the teaching network API."""

import pathlib
import sys
import unittest

import simpy

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))

from simpy_ds.blocking import Network
from simpy_ds_extensions import DuplicatingNetwork


class NetworkTest(unittest.TestCase):
    def test_lossless_message_is_delivered_once_after_its_delay(self):
        env = simpy.Environment()
        network = Network(env, nodes=["alice", "bob"], delay=2)
        received = []

        def bob():
            message = yield network.recv("bob")
            received.append((env.now, message))

        env.process(bob())
        network.send("alice", "bob", "hello", tag="greeting")
        env.run()

        self.assertEqual(received[0][0], 2)
        self.assertEqual(received[0][1].payload, "hello")
        self.assertEqual(received[0][1].tag, "greeting")
        self.assertEqual([entry["event"] for entry in network.trace], ["send", "deliver"])

    def test_dropped_message_never_reaches_the_inbox(self):
        env = simpy.Environment()
        network = Network(env, nodes=["alice", "bob"], drop_rate=1.0)

        network.send("alice", "bob", "lost")
        env.run()

        self.assertEqual(network.inbox_size("bob"), 0)
        self.assertEqual([entry["event"] for entry in network.trace], ["send", "drop"])

    def test_filtered_receive_leaves_non_matching_message_in_the_inbox(self):
        env = simpy.Environment()
        network = Network(env, nodes=["alice", "bob"], delay=0)
        received = []

        def bob():
            message = yield network.recv("bob", lambda item: item.tag == "ack")
            received.append(message)

        env.process(bob())
        network.send("alice", "bob", "first", tag="data")
        network.send("alice", "bob", "second", tag="ack")
        env.run()

        self.assertEqual(received[0].payload, "second")
        self.assertEqual(network.inbox_size("bob"), 1)
        leftover = env.run(network.recv("bob"))
        self.assertEqual(leftover.payload, "first")

    def test_broadcast_sends_one_message_to_each_other_node(self):
        env = simpy.Environment()
        network = Network(env, nodes=["alice", "bob", "carol"], delay=1)
        received = []

        def receive(node):
            message = yield network.recv(node)
            received.append((node, message))

        env.process(receive("bob"))
        env.process(receive("carol"))
        network.broadcast("alice", payload="announcement", tag="notice")
        env.run()

        self.assertEqual({node for node, _ in received}, {"bob", "carol"})
        self.assertEqual({message.payload for _, message in received}, {"announcement"})
        self.assertEqual(network.inbox_size("alice"), 0)


class DuplicatingNetworkTest(unittest.TestCase):
    def test_duplicate_extension_delivers_two_messages_when_enabled(self):
        env = simpy.Environment()
        network = DuplicatingNetwork(
            env,
            nodes=["alice", "bob"],
            delay=1,
            duplicate_rate=1.0,
            seed=7,
        )
        received = []

        def bob():
            received.append((yield network.recv("bob")))
            received.append((yield network.recv("bob")))

        env.process(bob())
        network.send("alice", "bob", "hello", tag="data")
        env.run()

        self.assertEqual([message.payload for message in received], ["hello", "hello"])
        self.assertEqual([message.deliver_at for message in received], [1, 1])
        self.assertNotEqual(received[0].seq, received[1].seq)
        self.assertEqual(
            [entry["event"] for entry in network.trace],
            ["send", "deliver", "duplicate"],
        )


if __name__ == "__main__":
    unittest.main()
