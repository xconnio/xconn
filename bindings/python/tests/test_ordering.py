import random
import threading
import time

from router_fixture import Router
from xconn import Result

COUNT = 100


def jitter():
    """Delay a handler so that handlers running concurrently finish out of order."""
    time.sleep(random.random() / 2000)


def test_blocking_events_arrive_in_publish_order():
    with Router("realm") as router, router.connect("msgpack") as subscriber, router.connect("msgpack") as publisher:
        received, done = [], threading.Event()

        def on_event(event):
            jitter()
            received.append(event.args[0])
            if len(received) == COUNT:
                done.set()

        subscriber.subscribe("ordered.events", on_event).send()
        for i in range(COUNT):
            publisher.publish("ordered.events").arg(i).option("acknowledge", True).send()

        assert done.wait(10)
        assert received == list(range(COUNT))


def test_blocking_progressive_input_arrives_in_order():
    with Router("realm") as router, router.connect("msgpack") as session:
        received = []

        def on_chunk(invocation):
            jitter()
            received.append(invocation.args[0])
            return None if invocation.details.get("progress") else Result.create("done")

        session.register("ordered.chunks", on_chunk).send()
        with session.call("ordered.chunks").arg(0).stream(progressive_input=True, progressive_results=False) as call:
            for chunk in range(1, COUNT - 1):
                call.write(chunk)
            call.end(COUNT - 1)
            assert call.receive().args == ["done"]

        assert received == list(range(COUNT))


def test_blocking_cancelled_progressive_input_skips_queued_chunks():
    with Router("realm") as router, router.connect("msgpack") as session:
        runs, started = [], threading.Event()

        def on_chunk(invocation):
            runs.append(invocation.args[0])
            if len(runs) == 1:
                started.set()
                while not invocation.cancelled:
                    time.sleep(0)
            return None

        session.register("ordered.cancel", on_chunk).send()
        with session.call("ordered.cancel").arg(0).stream(progressive_input=True, progressive_results=False) as call:
            assert started.wait(5)
            for chunk in range(1, 6):
                call.write(chunk)
            # Let the chunks queue behind the first before cancelling.
            time.sleep(0.1)
            call.cancel()

        time.sleep(0.3)
        assert runs == [0]


def test_blocking_events_continue_after_a_handler_raises_base_exception():
    with Router("realm") as router, router.connect("msgpack") as subscriber, router.connect("msgpack") as publisher:
        received, done = [], threading.Event()

        def on_event(event):
            received.append(event.args[0])
            if len(received) == 2:
                done.set()
            if event.args[0] == 0:
                raise SystemExit

        subscriber.subscribe("ordered.exit", on_event).send()
        for i in range(2):
            publisher.publish("ordered.exit").arg(i).option("acknowledge", True).send()

        assert done.wait(5)
        assert received == [0, 1]


def test_blocking_queued_events_are_dropped_when_the_session_ends():
    with Router("realm") as router, router.connect("msgpack") as publisher:
        subscriber = router.connect("msgpack")
        received, started = [], threading.Event()

        def on_event(event):
            received.append(event.args[0])
            started.set()
            time.sleep(0.2)

        subscriber.subscribe("ordered.leave", on_event).send()
        for i in range(5):
            publisher.publish("ordered.leave").arg(i).option("acknowledge", True).send()

        assert started.wait(5)
        subscriber.leave()
        time.sleep(0.5)
        assert received == [0]
