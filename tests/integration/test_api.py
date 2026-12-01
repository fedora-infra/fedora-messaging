# SPDX-FileCopyrightText: 2024 Red Hat, Inc
#
# SPDX-License-Identifier: GPL-2.0-or-later

"""Test the :mod:`fedora_messaging.api` APIs on a real broker."""

import re
import socket
import time
import uuid
from collections import defaultdict
from typing import cast, Optional, Union
from unittest import mock
from urllib.parse import quote

import pytest
import pytest_twisted
import treq
from pika.exceptions import AMQPError
from twisted.internet import defer, interfaces, reactor, task, threads
from twisted.web.client import RequestTransmissionFailed

from fedora_messaging import api, config, exceptions, message
from fedora_messaging.twisted.protocol import FedoraMessagingProtocolV2
from fedora_messaging.twisted.service import FedoraMessagingServiceV2

from .utils import RABBITMQ_HOST

HTTP_API = f"http://{RABBITMQ_HOST}:15672/api/"
HTTP_AUTH = ("guest", "guest")


def setup_function(function):
    """Ensure each test starts with a fresh Service and configuration."""
    config.conf = config.LazyConfig()
    config.conf["client_properties"]["app"] = function.__name__
    config.conf["amqp_url"] = f"amqp://{RABBITMQ_HOST}"
    if api._twisted_service:
        pytest_twisted.blockon(api._twisted_service.stopService())
    api._twisted_service = None


def teardown_function(function):
    """Ensure each test cleans up the Service and configuration after itself.

    The tests for the cli can run after these and they need a clean state."""
    config.conf = config.LazyConfig()
    config.conf["amqp_url"] = f"amqp://{RABBITMQ_HOST}"
    api._twisted_service = None


@pytest_twisted.inlineCallbacks
def retry_treq(
    method,
    *args,
    **kwargs,
):
    """Retry treq HTTP requests on specific exceptions.

    Args:
        method: The treq method to call (e.g., treq.put, treq.get)
        *args: Positional arguments to pass to the treq method
        exception_class: The exception class or tuple of exception classes to catch and retry on
        retries: Maximum number of retry attempts (default: 3)
        delay: Delay in seconds between retries (default: 1)
        **kwargs: Keyword arguments to pass to the treq method

    Returns:
        The response from the successful treq call

    Raises:
        The last exception if all retries are exhausted
    """
    exception_class: Union[type[BaseException], tuple[type[BaseException], ...]] = kwargs.pop(
        "exception_class"
    )
    retries: int = kwargs.pop("retries", 3)
    delay: float = kwargs.pop("delay", 1)
    last_exception: Optional[BaseException] = None
    for attempt in range(retries):
        try:
            response = yield method(*args, **kwargs)
            if config.COMPAT_TWISTED_USE_RETURNVALUE:
                defer.returnValue(response)
            else:
                return response
        except exception_class as e:
            last_exception = e
            if attempt < retries - 1:
                yield task.deferLater(cast(interfaces.IReactorTime, reactor), delay, lambda: None)
            continue
    if last_exception is not None:
        raise last_exception


@pytest_twisted.inlineCallbacks
def set_perm(username: str, read: str = ".*", write: str = ".*", configure: str = ".*"):
    url = f"{HTTP_API}permissions/%2F/{username}"
    body = {"configure": configure, "write": write, "read": read}
    resp = yield retry_treq(
        treq.put,
        url,
        json=body,
        auth=HTTP_AUTH,
        timeout=10,
        exception_class=(ConnectionError, RequestTransmissionFailed),
    )
    assert resp.code in (201, 204)


@pytest.fixture
def admin_user():
    """
    Fixture that creates a random admin user and deletes the user afterwards.

    Useful if the test wishes to alter permissions to test failure cases. Default
    permissions is complete access to the "/" vhost.

    Returns:
        The username of the new administrator. The password is "guest".
    """
    # Create a user with no permissions
    username = str(uuid.uuid4())
    url = f"{HTTP_API}users/{username}"
    body = {"username": username, "password": "guest", "tags": "administrator"}
    deferred_resp = treq.put(url, json=body, auth=HTTP_AUTH, timeout=3)

    @pytest_twisted.inlineCallbacks
    def cp(resp):
        assert resp.code == 201
        yield set_perm(username)

    deferred_resp.addCallbacks(cp, cp)
    pytest_twisted.blockon(deferred_resp)
    yield username

    # Cleanup
    deferred_resp = treq.delete(url, auth=HTTP_AUTH, timeout=3)
    pytest_twisted.blockon(deferred_resp)


@pytest_twisted.inlineCallbacks
def get_queue(queue_dict, delay=10):
    """
    Retrieve data about a queue in the broker in the default vhost ("/").

    Args:
        delay: Time to wait before querying the server. It can take some time for
            everything to settle and become available in the HTTP API. 10 seconds
            was arrived at after intermittent failures at lower values.

    Returns:
        dict: A dictionary representation of the queue.
    """
    queues = list(queue_dict.keys())
    name = queues[0]
    # Assert both messages are delivered, no messages are un-acked, and only one
    # message got a positive acknowledgment.
    url = f"{HTTP_API}queues/%2F/{name}"
    server_queue = yield task.deferLater(reactor, delay, treq.get, url, auth=HTTP_AUTH, timeout=3)
    server_queue = yield server_queue.json()
    if config.COMPAT_TWISTED_USE_RETURNVALUE:
        defer.returnValue(server_queue)
    else:
        return server_queue


@pytest_twisted.inlineCallbacks
def delete_queue(queue_name: str):
    resp = yield treq.delete(f"{HTTP_API}queues/%2F/{queue_name}", auth=HTTP_AUTH, timeout=3)
    assert resp.code in (204, 404)


@pytest_twisted.inlineCallbacks
def unbind_queue(queue_name: str):
    bindings_resp = yield treq.get(
        f"{HTTP_API}bindings/%2F/e/amq.topic/q/{queue_name}", auth=HTTP_AUTH, timeout=3
    )
    bindings = yield bindings_resp.json()
    for binding in bindings:
        resp = yield treq.delete(
            f"{HTTP_API}bindings/%2F/e/amq.topic/q/{queue_name}/{binding['properties_key']}",
            auth=HTTP_AUTH,
            timeout=3,
        )
        assert resp.code == 204


@pytest_twisted.inlineCallbacks
def kill_connection(app_name: str):
    for _ in range(10):
        conns = yield task.deferLater(
            cast(interfaces.IReactorTime, reactor),
            1,
            treq.get,
            HTTP_API + "connections",
            auth=HTTP_AUTH,
            timeout=3,
        )
        conns = yield conns.json()
        this_conn = [
            c
            for c in conns
            if "app" in c["client_properties"] and c["client_properties"]["app"] == app_name
        ]
        if this_conn:
            cname = quote(this_conn[0]["name"])
            yield treq.delete(HTTP_API + "connections/" + cname, auth=HTTP_AUTH, timeout=3)
            break
    else:
        pytest.fail("Unable to find and kill connection!")


@pytest.fixture
def queue_and_binding():
    queue = str(uuid.uuid4())
    queues = {
        queue: {
            "durable": True,
            "exclusive": False,
            "auto_delete": False,
            "arguments": {"x-expires": 60 * 1000, "x-queue-type": "quorum"},
        }
    }
    bindings = [{"queue": queue, "exchange": "amq.topic", "routing_keys": ["#"]}]
    yield queues, bindings
    pytest_twisted.blockon(delete_queue(queue))


@pytest_twisted.inlineCallbacks
def test_twisted_consume_halt_consumer(queue_and_binding):
    """
    Assert raising HaltConsumer works with :func:`fedora_messaging.api.twisted_consume`
    API.
    """
    queues, bindings = queue_and_binding
    msg = message.Message(
        topic="nice.message",
        headers={"niceness": "very"},
        body={"encouragement": "You're doing great!"},
    )
    expected_headers = {
        "fedora_messaging_severity": 20,
        "fedora_messaging_schema": "base.message",
        "fedora_messaging_schema_package": "fedora_messaging",
        "priority": 0,
        "niceness": "very",
    }
    messages_received = []

    def callback(message):
        """Count to 3 and quit."""
        messages_received.append(message)
        if len(messages_received) == 3:
            raise exceptions.HaltConsumer()

    consumers = yield api.twisted_consume(callback, bindings, queues)

    # Assert the server reports a consumer
    server_queue = yield get_queue(queues)
    assert server_queue["consumers"] == 1

    for _ in range(0, 3):
        yield threads.deferToThread(api.publish, msg, "amq.topic")

    consumers[0].result.addTimeout(10, reactor)
    try:
        yield consumers[0].result
    except exceptions.HaltConsumer as e:
        assert len(messages_received) == 3
        assert e.exit_code == 0
        for m in messages_received:
            assert "nice.message" == m.topic
            assert {"encouragement": "You're doing great!"} == m.body
            assert "sent-at" in m._headers
            del m._headers["sent-at"]
            assert expected_headers == m._headers
        server_queue = yield get_queue(queues)
        assert server_queue["consumers"] == 0
        # Verify stats
        assert consumers[0].stats.received == 3
        assert consumers[0].stats.processed == 3
        assert consumers[0].stats.rejected == 0
    except (defer.TimeoutError, defer.CancelledError):
        yield consumers[0].cancel()
        pytest.fail("Timeout reached without consumer halting!")
    else:
        yield consumers[0].cancel()


@pytest_twisted.inlineCallbacks
def test_twisted_stop_service(queue_and_binding):
    """
    Assert stopping the service, which happens when the reactor shuts down, waits
    for consumers to finish processing and then cancels them before closing the connection.
    """
    queues, bindings = queue_and_binding
    message_received, message_processed = defer.Deferred(), defer.Deferred()

    def callback(message):
        """Callback when the message is received, introduce a delay, then callback again."""
        reactor.callFromThread(message_received.callback, None)
        time.sleep(5)
        reactor.callFromThread(message_processed.callback, None)

    consumers = yield api.twisted_consume(callback, bindings, queues)
    yield threads.deferToThread(api.publish, message.Message(), "amq.topic")

    consumers[0].result.addTimeout(10, reactor)
    message_received.addTimeout(10, reactor)
    try:
        yield message_received
    except (defer.TimeoutError, defer.CancelledError):
        yield consumers[0].cancel()
        pytest.fail("Timeout reached without consumer receiving message!")

    assert not message_processed.called
    deferred_stop = api._twisted_service.stopService()

    message_processed.addTimeout(10, reactor)
    try:
        yield message_processed
        # The request to stop should wait on the message to be processed
        assert deferred_stop.called is False
    except (defer.TimeoutError, defer.CancelledError):
        pytest.fail("Timeout reached without consumer processing message")
    yield deferred_stop


@pytest_twisted.inlineCallbacks
def test_twisted_consume_cancel(queue_and_binding):
    """Assert canceling works with :func:`fedora_messaging.api.twisted_consume` API."""
    queues, bindings = queue_and_binding

    # Assert that the number of consumers we think we started is the number the
    # server things we started. This will fail if other tests don't clean up properly.
    # If it becomes problematic perhaps each test should have a vhost.
    consumers = yield api.twisted_consume(lambda m: None, bindings, queues)
    consumers[0].result.addErrback(pytest.fail)

    server_queue = yield get_queue(queues)
    assert server_queue["consumers"] == 1

    try:
        d = consumers[0].cancel()
        d.addTimeout(5, reactor)
        yield d

        # Assert the consumer.result deferred has called back when the cancel
        # deferred fires.
        assert consumers[0].result.called

        # Finally make sure the server agrees that the consumer is canceled.
        server_queue = yield get_queue(queues)
        assert server_queue["consumers"] == 0
    except (defer.TimeoutError, defer.CancelledError):
        pytest.fail("Timeout reached without consumer halting!")


@pytest_twisted.inlineCallbacks
def test_twisted_consume_halt_consumer_requeue(queue_and_binding):
    """Assert raising HaltConsumer with requeue=True re-queues the message."""
    queues, bindings = queue_and_binding
    msg = message.Message(
        topic="nice.message",
        headers={"niceness": "very"},
        body={"encouragement": "You're doing great!"},
    )

    def callback(message):
        raise exceptions.HaltConsumer(exit_code=1, requeue=True)

    # Assert that the number of consumers we think we started is the number the
    # server things we started. This will fail if other tests don't clean up properly.
    # If it becomes problematic perhaps each test should have a vhost.
    consumers = yield api.twisted_consume(callback, bindings, queues)
    yield threads.deferToThread(api.publish, msg, "amq.topic")

    consumers[0].result.addTimeout(10, reactor)
    try:
        yield consumers[0].result
    except exceptions.HaltConsumer as e:
        # Assert there are no consumers for the queue, and that there's a ready message
        assert e.exit_code == 1

        server_queue = yield get_queue(queues)
        assert server_queue["consumers"] == 0
        assert server_queue["messages_ready"] == 1
        # Verify stats
        assert consumers[0].stats.received == 1
        assert consumers[0].stats.processed == 0
        assert consumers[0].stats.rejected == 1
    except (defer.TimeoutError, defer.CancelledError):
        yield consumers[0].cancel()
        pytest.fail("Timeout reached without consumer halting!")
    else:
        yield consumers[0].cancel()


@pytest_twisted.inlineCallbacks
def test_twisted_consume_drop_message(queue_and_binding):
    """Assert raising Drop causes the message to be dropped, but processing continues."""
    queues, bindings = queue_and_binding
    msg = message.Message(
        topic="nice.message",
        headers={"niceness": "very"},
        body={"encouragement": "You're doing great!"},
    )
    dropped_messages = []

    def callback(message):
        """Drop 1 message and then halt on the second message."""
        dropped_messages.append(message)
        if len(dropped_messages) == 2:
            raise exceptions.HaltConsumer()
        raise exceptions.Drop()

    # Assert that the number of consumers we think we started is the number the
    # server things we started. This will fail if other tests don't clean up properly.
    # If it becomes problematic perhaps each test should have a vhost.
    consumers = yield api.twisted_consume(callback, bindings, queues)
    yield threads.deferToThread(api.publish, msg, "amq.topic")
    yield threads.deferToThread(api.publish, msg, "amq.topic")

    consumers[0].result.addTimeout(10, reactor)
    try:
        yield consumers[0].result
    except exceptions.HaltConsumer:
        # Assert both messages are delivered, no messages are un-acked, and only one
        # message got a positive acknowledgment.
        server_queue = yield get_queue(queues)
        assert server_queue["consumers"] == 0
        assert server_queue["messages"] == 0
        # Verify stats
        assert consumers[0].stats.received == 2
        assert consumers[0].stats.processed == 1  # The message raising HaltConsumer
        assert consumers[0].stats.dropped == 1
    except (defer.TimeoutError, defer.CancelledError):
        yield consumers[0].cancel()
        pytest.fail("Timeout reached without consumer halting!")
    else:
        yield consumers[0].cancel()


@pytest_twisted.inlineCallbacks
def test_twisted_consume_nack_message(queue_and_binding):
    """Assert raising Nack causes the message to be replaced in the queue."""
    queues, bindings = queue_and_binding
    msg = message.Message(
        topic="nice.message",
        headers={"niceness": "very"},
        body={"encouragement": "You're doing great!"},
    )
    nacked_messages = []

    def callback(message):
        """Nack the message, then halt."""
        nacked_messages.append(message)
        if len(nacked_messages) == 2:
            raise exceptions.HaltConsumer()
        raise exceptions.Nack()

    # Assert that the number of consumers we think we started is the number the
    # server things we started. This will fail if other tests don't clean up properly.
    # If it becomes problematic perhaps each test should have a vhost.
    consumers = yield api.twisted_consume(callback, bindings, queues)
    yield threads.deferToThread(api.publish, msg, "amq.topic")

    consumers[0].result.addTimeout(10, reactor)
    try:
        yield consumers[0].result
    except exceptions.HaltConsumer:
        # Assert the message was delivered, redelivered when Nacked, then acked by HaltConsumer
        server_queue = yield get_queue(queues)
        assert server_queue["consumers"] == 0
        assert server_queue["messages"] == 0
        # Verify stats
        assert consumers[0].stats.received == 2
        assert consumers[0].stats.processed == 1  # The message raising HaltConsumer
        assert consumers[0].stats.rejected == 1
    except (defer.TimeoutError, defer.CancelledError):
        yield consumers[0].cancel()
        pytest.fail("Timeout reached without consumer halting!")
    else:
        yield consumers[0].cancel()


@pytest_twisted.inlineCallbacks
def test_twisted_consume_general_exception(queue_and_binding):
    """
    Assert if the callback raises an unhandled exception, it is passed on to the
    consumer.result and the message is re-queued.
    """
    queues, bindings = queue_and_binding
    msg = message.Message(
        topic="nice.message",
        headers={"niceness": "very"},
        body={"encouragement": "You're doing great!"},
    )

    def callback(message):
        """An *exceptionally* useless callback"""
        raise Exception("Oh the huge manatee")

    # Assert that the number of consumers we think we started is the number the
    # server things we started. This will fail if other tests don't clean up properly.
    # If it becomes problematic perhaps each test should have a vhost.
    consumers = yield api.twisted_consume(callback, bindings, queues)
    yield threads.deferToThread(api.publish, msg, "amq.topic")

    consumers[0].result.addTimeout(10, reactor)
    try:
        yield consumers[0].result
        pytest.fail("Expected an exception to be raised.")
    except (defer.TimeoutError, defer.CancelledError):
        yield consumers[0].cancel()
        pytest.fail("Timeout reached without consumer halting!")
    except Exception as e:
        # Assert the message was delivered and re-queued when the consumer crashed.
        assert e.args[0] == "Oh the huge manatee"
        server_queue = yield get_queue(queues)
        assert server_queue["consumers"] == 0
        assert server_queue["messages"] == 1
        # Verify stats
        assert consumers[0].stats.received == 1
        assert consumers[0].stats.failed == 1
    finally:
        yield consumers[0].cancel()


@pytest_twisted.inlineCallbacks
def test_twisted_consume_connection_reset(queue_and_binding):
    """
    Assert consuming works across connections and handles connection resets.

    This test sets up a queue, publishes 2 messages to itself, then kills all active
    connections on the broker. It then sends a third message and asserts the consumer
    gets it.
    """
    queues, bindings = queue_and_binding
    msg = message.Message(
        topic="nice.message",
        headers={"niceness": "very"},
        body={"encouragement": "You're doing great!"},
    )
    messages_received = []
    two_received = defer.Deferred()  # Fired by the callback on 2 messages

    def callback(message):
        """Count to, 2, fire a deferred, then count to 3 and quit."""
        messages_received.append(message)
        if len(messages_received) == 2:
            two_received.callback(None)
        if len(messages_received) == 3:
            raise exceptions.HaltConsumer()

    consumers = yield api.twisted_consume(callback, bindings, queues)

    # Wait for two messages to get through, kill the connection, and then send
    # the third and wait for the consumer to finish
    yield threads.deferToThread(api.publish, msg, "amq.topic")
    yield threads.deferToThread(api.publish, msg, "amq.topic")
    two_received.addTimeout(10, reactor)
    try:
        yield two_received
    except (defer.TimeoutError, defer.CancelledError):
        pytest.fail("Timeout reached without receiving first two messages")

    yield kill_connection("test_twisted_consume_connection_reset")

    # The consumer should receive this third message after restarting its connection
    # and then it should exit gracefully.
    yield threads.deferToThread(api.publish, msg, "amq.topic")
    consumers[0].result.addTimeout(10, reactor)
    try:
        yield consumers[0].result
    except exceptions.HaltConsumer:
        assert len(messages_received) == 3
    except (defer.TimeoutError, defer.CancelledError):
        yield consumers[0].cancel()
        pytest.fail("Timeout reached without consumer halting!")
    else:
        yield consumers[0].cancel()


@pytest_twisted.inlineCallbacks
def test_twisted_consume_serverside_cancel(queue_and_binding):
    """
    Assert the consumer halts and ``consumer.result`` errbacks when the server
    explicitly cancels the consumer (by deleting the queue).
    """
    queues, bindings = queue_and_binding

    consumers = yield api.twisted_consume(lambda x: None, bindings, queues)

    # Delete the queue and assert the consumer errbacks
    yield delete_queue(next(iter(queues.keys())))

    consumers[0].result.addTimeout(10, reactor)
    try:
        yield consumers[0].result
        pytest.fail("Consumer did not errback!")
    except exceptions.ConsumerCanceled:
        pass
    except (defer.TimeoutError, defer.CancelledError):
        pytest.fail("Timeout reached without consumer calling its errback!")


@pytest.fixture
def consumer_timeout():
    # queues, bindings = queue_and_binding
    # queue_name = next(iter(queues.keys()))

    # Set consumer acknowledgement timeout to 1s
    body = {
        "policies": [
            {
                "vhost": "/",
                "name": "consumer_timeout",
                "pattern": ".*",
                "apply-to": "queues",
                "definition": {
                    "consumer-timeout": 1000,
                },
                "priority": 0,
            }
        ]
    }
    d_response = treq.post(f"{HTTP_API}definitions/%2F/", json=body, auth=HTTP_AUTH, timeout=3)
    response = pytest_twisted.blockon(d_response)
    assert response.code == 204
    yield
    d_response = treq.delete(f"{HTTP_API}policies/%2F/consumer_timeout", auth=HTTP_AUTH, timeout=3)
    response = pytest_twisted.blockon(d_response)
    assert response.code == 204


@pytest_twisted.inlineCallbacks
def test_twisted_consume_consumer_timeout(consumer_timeout, queue_and_binding, caplog):
    """Check that the consumer handles acknowledgement timeouts.

    See: https://www.rabbitmq.com/docs/consumers#acknowledgement-timeout
    """
    queues, bindings = queue_and_binding

    msg = message.Message(
        topic="nice.message",
        headers={"niceness": "very"},
        body={"encouragement": "You're doing great!"},
    )
    messages_received = []

    def callback(message):
        """Wait a few seconds on each message, quit on the 2nd."""
        messages_received.append(message)
        if len(messages_received) == 1:
            # Unfortunately the timeout is evaluated server-side at 1 minute intervals :-(
            time.sleep(70)
        else:
            raise exceptions.HaltConsumer()

    # Only ever hold one unacknowledged delivery. Since pika 1.5 replies Basic.CancelOk
    # immediately, a second unacknowledged delivery timing out after the cancellation makes
    # the broker close the channel with 406 instead, which makes this test race.
    with mock.patch.dict(config.conf, {"qos": {"prefetch_size": 0, "prefetch_count": 1}}):
        consumers = yield api.twisted_consume(callback, bindings, queues)

    # Wait for a message to get through, and then send
    # the second and wait for the consumer to finish
    yield threads.deferToThread(api.publish, msg, "amq.topic")
    yield threads.deferToThread(api.publish, msg, "amq.topic")

    # Delete the queue and assert the consumer errbacks
    # consumers[0].result.addTimeout(10, reactor)
    consumers[0].result.addTimeout(80, reactor)
    try:
        yield consumers[0].result
        pytest.fail("Consumer did not errback!")
    except (defer.TimeoutError, defer.CancelledError):
        pytest.fail("Timeout reached without consumer stopping!")
    except exceptions.ConsumerCanceled:
        # Modern version of RabbitMQ (4.3.1 at least) and Pika (1.4.1) lead to a ConsumerCanceled
        # instead. This currently causes the CLI to exit non-zero, which I guess is fine.
        assert len(messages_received) == 1
        fm_logs = [r for r in caplog.records if r.name.startswith("fedora_messaging.")]
        assert len(fm_logs) == 1
        assert fm_logs[0].levelname == "ERROR"
        assert fm_logs[0].message.endswith("was canceled by the AMQP broker!")
    except exceptions.HaltConsumer as e:
        assert len(messages_received) == 2
        assert e.exit_code == 0
        fm_logs = [r for r in caplog.records if r.name.startswith("fedora_messaging.")]
        assert len(fm_logs) == 1
        assert fm_logs[0].levelname == "WARNING"
        assert fm_logs[0].message.startswith("The channel was closed by the server, ")
        assert "Consuming will resume" in fm_logs[0].message


@pytest_twisted.inlineCallbacks
def test_no_vhost_permissions(admin_user, queue_and_binding):
    """Assert a hint is given if the user doesn't have any access to the vhost"""
    url = f"{HTTP_API}permissions/%2F/{admin_user}"
    resp = yield treq.delete(url, auth=HTTP_AUTH, timeout=3)
    assert resp.code == 204

    queues, _ = queue_and_binding

    amqp_url = f"amqp://{admin_user}:guest@{RABBITMQ_HOST}:5672/%2F"
    with mock.patch.dict(config.conf, {"amqp_url": amqp_url}):
        try:
            yield api.twisted_consume(lambda x: None, [], queues)
        except exceptions.ConnectionException as e:
            assert e.reason == (
                "The TCP connection appears to have started, but the TLS or AMQP "
                "handshake with the broker failed; check your connection and "
                "authentication parameters and ensure your user has permission "
                "to access the vhost"
            )


@pytest_twisted.inlineCallbacks
def test_no_read_permissions_queue_read_failure_pika1(admin_user, queue_and_binding):
    """
    Assert an errback occurs when unable to read from the queue due to
    permissions. This is a bit weird because the consumer has permission to
    register itself, but not to actually read from the queue so the result is
    what errors back.
    """
    queues = queue_and_binding[0]
    yield set_perm(admin_user, read="")

    amqp_url = f"amqp://{admin_user}:guest@{RABBITMQ_HOST}:5672/%2F"
    with mock.patch.dict(config.conf, {"amqp_url": amqp_url}):
        try:
            consumers = api.twisted_consume(lambda x: None, [], queues)
            consumers.addTimeout(5, reactor)
            yield consumers
            pytest.fail("Call failed to raise an exception")
        except exceptions.PermissionException as e:
            error_match = re.match(
                r"ACCESS_REFUSED - (read )?access to queue '[\w-]+' in vhost '/' refused "
                r"for user '[\w-]+'",
                str(e.reason),
            )
            assert error_match is not None
        except (defer.TimeoutError, defer.CancelledError):
            pytest.fail("Timeout reached without consumer calling its errback!")


@pytest_twisted.inlineCallbacks
def test_no_read_permissions_bind_failure(admin_user, queue_and_binding):
    """Assert the call to twisted_consume errbacks on read permissions errors on binding."""
    queues, bindings = queue_and_binding
    yield set_perm(admin_user, read="")

    amqp_url = f"amqp://{admin_user}:guest@{RABBITMQ_HOST}:5672/%2F"
    try:
        with mock.patch.dict(config.conf, {"amqp_url": amqp_url}):
            yield api.twisted_consume(lambda x: None, bindings, queues)
        pytest.fail("Call failed to raise an exception")
    except exceptions.BadDeclaration as e:
        e.reason = cast(AMQPError, e.reason)
        assert e.reason.args[0] == 403
        error_match = re.match(
            r"ACCESS_REFUSED - (read )?access to exchange 'amq\.topic' in vhost '/' refused "
            r"for user '[\w-]+'",
            e.reason.args[1],
        )
        assert error_match is not None


@pytest_twisted.inlineCallbacks
def test_no_write_permissions(admin_user, queue_and_binding):
    """Assert the call to twisted_consume errbacks on write permissions errors."""
    queues, bindings = queue_and_binding
    yield set_perm(admin_user, write="")

    amqp_url = f"amqp://{admin_user}:guest@{RABBITMQ_HOST}:5672/%2F"
    try:
        with mock.patch.dict(config.conf, {"amqp_url": amqp_url}):
            yield api.twisted_consume(lambda x: None, bindings, queues)
        pytest.fail("Call failed to raise an exception")
    except exceptions.BadDeclaration as e:
        e.reason = cast(AMQPError, e.reason)
        assert e.reason.args[0] == 403
        error_match = re.match(
            r"ACCESS_REFUSED - (write )?access to queue '[\w-]+' in vhost '/' refused "
            r"for user '[\w-]+'",
            e.reason.args[1],
        )
        assert error_match is not None


@pytest_twisted.inlineCallbacks
def test_twisted_consume_invalid_message(queue_and_binding):
    """Assert messages that fail validation are nacked."""
    queues, bindings = queue_and_binding
    bindings[0]["routing_keys"] = ["test_twisted_invalid_message"]

    consumers = yield api.twisted_consume(
        lambda x: pytest.fail("Message should be nacked"), bindings, queues
    )

    url = HTTP_API + "exchanges/%2F/amq.topic/publish"
    body = {
        "properties": {},
        "routing_key": "test_twisted_invalid_message",
        "payload": "not json",
        "payload_encoding": "string",
    }
    response = yield treq.post(url, json=body, auth=HTTP_AUTH, timeout=3)
    response = yield response.json()
    assert response["routed"] is True
    yield consumers[0].cancel()


@pytest_twisted.inlineCallbacks
def test_twisted_consume_update_callback(queue_and_binding):
    """Assert a second call to consume updates an existing callback."""
    queues, bindings = queue_and_binding

    callback1 = defer.Deferred()
    callback2 = defer.Deferred()

    consumers1 = yield api.twisted_consume(
        lambda m: reactor.callFromThread(callback1.callback, m), bindings, queues
    )
    yield threads.deferToThread(api.publish, message.Message(), "amq.topic")
    callback1.addTimeout(10, reactor)
    try:
        yield callback1
    except (defer.TimeoutError, defer.CancelledError):
        pytest.fail("Never received message for initial callback")

    consumers2 = yield api.twisted_consume(
        lambda m: reactor.callFromThread(callback2.callback, m), bindings, queues
    )
    yield threads.deferToThread(api.publish, message.Message(), "amq.topic")
    callback2.addTimeout(10, reactor)
    try:
        yield callback2
    except (defer.TimeoutError, defer.CancelledError):
        pytest.fail("Never received message for updated callback")

    assert consumers1[0]._tag == consumers2[0]._tag

    yield consumers2[0].cancel()


@pytest_twisted.inlineCallbacks
def test_publish_channel_error(queue_and_binding):
    """Assert publishing recovers from a channel error."""
    queues, bindings = queue_and_binding
    storage = defaultdict(int)

    def counting_callback(message):
        storage[message.topic] += 1
        if storage[message.topic] == 2:
            raise exceptions.HaltConsumer()

    @pytest_twisted.inlineCallbacks
    def delayed_publish():
        """Publish, break the channel, and publish again."""
        yield threads.deferToThread(api.publish, message.Message(), "amq.topic")
        protocol = yield cast(
            FedoraMessagingServiceV2, api._twisted_service
        ).factory.when_connected()
        yield protocol._publish_channel.close()
        yield threads.deferToThread(api.publish, message.Message(), "amq.topic")

    reactor.callLater(seconds=5, f=delayed_publish)

    deferred_consume = threads.deferToThread(api.consume, counting_callback, bindings, queues)
    deferred_consume.addTimeout(30, reactor)
    try:
        yield deferred_consume
        pytest.fail("consume should have raised an exception")
    except (defer.TimeoutError, defer.CancelledError):
        pytest.fail("Consumer did not receive both messages")
    except exceptions.HaltConsumer as e:
        assert 0 == e.exit_code


@pytest_twisted.inlineCallbacks
def test_protocol_publish_connection_error(queue_and_binding):
    """Assert individual protocols raise connection exceptions if closed."""
    api._init_twisted_service()
    api._twisted_service = cast(FedoraMessagingServiceV2, api._twisted_service)
    protocol = yield api._twisted_service.factory.when_connected()
    yield protocol.close()
    try:
        yield protocol.publish(message.Message(), "amq.topic")
        pytest.fail("Expected a ConnectionException")
    except exceptions.ConnectionException:
        pass


@pytest_twisted.inlineCallbacks
def test_protocol_publish_forbidden(admin_user):
    """Assert individual protocols raise exceptions when the topic is not allowed."""
    url = f"{HTTP_API}topic-permissions/%2F/{admin_user}"
    body = {"exchange": "amq.topic", "write": "^allowed$", "read": ".*"}
    resp = yield treq.put(url, json=body, auth=HTTP_AUTH, timeout=3)
    assert resp.code == 201

    amqp_url = f"amqp://{admin_user}:guest@{RABBITMQ_HOST}:5672/%2F"
    with mock.patch.dict(config.conf, {"amqp_url": amqp_url}):
        api._init_twisted_service()
        api._twisted_service = cast(FedoraMessagingServiceV2, api._twisted_service)
        protocol: FedoraMessagingProtocolV2 = (yield api._twisted_service.factory.when_connected())
        d = protocol.publish(message.Message(topic="not-allowed"), "amq.topic")
        d.addTimeout(5, reactor)
        try:
            yield d
            pytest.fail("Publish failed to raise an exception")
        except (defer.TimeoutError, defer.CancelledError):
            pytest.fail("Publishing hit the timeout, probably stuck in a retry loop")
        except exceptions.PublishForbidden as e:
            e.reason = cast(AMQPError, e.reason)
            assert e.reason.args[0] == 403
            error_match = re.match(
                r"ACCESS_REFUSED - (write )?access to topic 'not-allowed' in "
                r"exchange 'amq.topic' in vhost '/' refused for user '[\w-]+'",
                e.reason.args[1],
            )
            assert error_match is not None
        # Now try on an allowed topic
        yield protocol.publish(message.Message(topic="allowed"), "amq.topic")


@pytest_twisted.inlineCallbacks
def test_protocol_publish_forbidden_in_vhost(admin_user):
    """Assert individual protocols raise a forbidden exception immediately when
    the user is not allowed to publish against the virtual host."""
    yield set_perm(admin_user, write="")

    amqp_url = f"amqp://{admin_user}:guest@{RABBITMQ_HOST}:5672/%2F"
    with mock.patch.dict(config.conf, {"amqp_url": amqp_url}):
        try:
            api._init_twisted_service()
            api._twisted_service = cast(FedoraMessagingServiceV2, api._twisted_service)
            protocol = yield api._twisted_service.factory.when_connected()
            d = protocol.publish(message.Message(topic="not-allowed"), "amq.topic")
            d.addTimeout(5, reactor)
            yield d
            pytest.fail("Publish failed to raise an exception")
        except (defer.TimeoutError, defer.CancelledError):
            pytest.fail("Publishing hit the timeout, probably stuck in a retry loop")
        except exceptions.PublishForbidden as e:
            e.reason = cast(AMQPError, e.reason)
            assert e.reason.args[0] == 403
            error_match = re.match(
                r"ACCESS_REFUSED - (write )?access to exchange 'amq.topic' in "
                r"vhost '/' refused for user '[\w-]+'",
                e.reason.args[1],
            )
            assert error_match is not None


@pytest_twisted.inlineCallbacks
def test_publish_from_callback(queue_and_binding):
    """Assert a consumer can publish."""
    queues, bindings = queue_and_binding
    received = []

    def publishing_callback(msg):
        received.append(msg)
        if msg.topic == "repeat":
            raise exceptions.HaltConsumer()
        new_msg = message.Message(topic="repeat", body={"received": msg.body})
        threads.blockingCallFromThread(reactor, api.twisted_publish, new_msg)

    @pytest_twisted.inlineCallbacks
    def delayed_publish():
        """Publish, break the channel, and publish again."""
        yield threads.deferToThread(api.publish, message.Message(topic="source"), "amq.topic")
        yield cast(FedoraMessagingServiceV2, api._twisted_service).factory.when_connected()

    reactor.callLater(seconds=5, f=delayed_publish)

    deferred_consume = threads.deferToThread(api.consume, publishing_callback, bindings, queues)
    deferred_consume.addTimeout(30, reactor)
    try:
        yield deferred_consume
        pytest.fail("consume should have raised an exception")
    except (defer.TimeoutError, defer.CancelledError):
        pytest.fail("Consumer did not receive both messages")
    except exceptions.HaltConsumer as e:
        assert 0 == e.exit_code
    assert [m.topic for m in received] == ["source", "repeat"]


@pytest_twisted.inlineCallbacks
def test_pub_sub_default_settings(queue_and_binding):
    """
    Assert publishing and subscribing works with the default configuration.

    This should work because the publisher uses the 'amq.topic' exchange by
    default and the consumer also uses the 'amq.topic' exchange with its
    auto-named queue and a default subscription key of '#'.
    """
    queues, bindings = queue_and_binding
    storage = defaultdict(int)

    # Consumer setup
    def counting_callback(message):
        storage[message.topic] += 1
        if storage[message.topic] == 3:
            raise exceptions.HaltConsumer()

    deferred_consume = threads.deferToThread(api.consume, counting_callback, bindings, queues)

    @pytest_twisted.inlineCallbacks
    def delayed_publish():
        """Give the consumer time to setup."""
        msg = message.Message(
            topic="nice.message",
            headers={"niceness": "very"},
            body={"encouragement": "You're doing great!"},
        )
        for _ in range(0, 3):
            try:
                yield threads.deferToThread(api.publish, msg, "amq.topic")
            except exceptions.ConnectionException:
                pytest.fail("Failed to publish message, is the broker running?")

    reactor.callLater(seconds=5, f=delayed_publish)
    deferred_consume.addTimeout(30, reactor)
    try:
        yield deferred_consume
        pytest.fail("consume should have raised an exception")
    except (defer.TimeoutError, defer.CancelledError):
        pytest.fail("Timeout reached without consumer halting!")
    except exceptions.HaltConsumer as e:
        assert 0 == e.exit_code


@pytest.fixture
def bad_amqp_url():
    amqp_url_backup = config.conf["amqp_url"]
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("", 0))
    config.conf["amqp_url"] = f"amqp://{RABBITMQ_HOST}:{sock.getsockname()[1]}/"
    yield
    config.conf["amqp_url"] = amqp_url_backup
    sock.close()
    # The cached service is borked, reset it.
    api._twisted_service = None


@pytest_twisted.inlineCallbacks
def test_pub_timeout(bad_amqp_url):
    """Assert PublishTimeout is raised if a connection just hangs."""
    try:
        yield threads.deferToThread(api.publish, api.Message(), timeout=5)
    except Exception as e:
        if not isinstance(e, exceptions.PublishTimeout):
            pytest.fail(f"Expected a timeout exception, not {e}")
    # Ensure the deferred has been renewed
    assert (
        cast(FedoraMessagingServiceV2, api._twisted_service).factory.when_connected().called
        is False
    )


@pytest_twisted.inlineCallbacks
def test_passive_declare_queue_missing_on_reconnect(admin_user, queue_and_binding, caplog):
    """
    Assert that when passive declares are enabled, the connection restarts, and declaring
    the queue fails, the factory retries the connection.
    """
    queues, bindings = queue_and_binding
    queue_name = next(iter(queues.keys()))
    msg = message.Message(
        topic="nice.message",
        headers={"niceness": "very"},
        body={"encouragement": "You're doing great!"},
    )
    messages_received = []

    def callback(m):
        messages_received.append(m)
        raise exceptions.HaltConsumer()

    # The consumer will create the queue, and then we'll adjust the config to not do that
    # again. When we bonk the queue later the server will send it a 404.
    amqp_url = f"amqp://{admin_user}:guest@{RABBITMQ_HOST}:5672/%2F"
    with mock.patch.dict(config.conf, {"amqp_url": amqp_url}):
        consumers = yield api.twisted_consume(callback, bindings, queues)

    config.conf["passive_declares"] = True
    yield kill_connection("test_passive_declare_queue_missing_on_reconnect")
    yield delete_queue(queue_name)

    # Wait for the factory to retry and fail with BadDeclaration, then disable
    # passive declares so the next retry re-creates the queue and succeeds.
    yield task.deferLater(reactor, 5, lambda: None)
    config.conf["passive_declares"] = False
    for _ in range(30):
        resp = yield task.deferLater(
            reactor,
            1,
            treq.get,
            f"{HTTP_API}queues/%2F/{queue_name}",
            auth=HTTP_AUTH,
            timeout=3,
        )
        if resp.code == 200:
            break
    else:
        yield consumers[0].cancel()
        pytest.fail("Queue was not re-created after retry!")

    # Now test the binding bad declaration
    yield set_perm(admin_user, write="")  # Prevent the user from recreating the binding
    yield kill_connection("test_passive_declare_queue_missing_on_reconnect")
    yield unbind_queue(queue_name)
    # Wait for the factory to retry and fail with BadDeclaration, then restore permissions
    # so the next retry re-creates the binding and succeeds.
    yield task.deferLater(reactor, 5, lambda: None)
    yield set_perm(admin_user, write=".*")

    for _ in range(30):
        resp = yield task.deferLater(
            reactor,
            1,
            treq.get,
            f"{HTTP_API}bindings/%2F/e/amq.topic/q/{queue_name}",
            auth=HTTP_AUTH,
            timeout=3,
        )
        current_bindings = yield resp.json()
        if len(current_bindings) == 1:
            break
    else:
        yield consumers[0].cancel()
        pytest.fail("Queue was not re-created after retry!")

    # Publish a message to make sure we are still consuming
    yield threads.deferToThread(api.publish, msg, "amq.topic")

    consumers[0].result.addTimeout(30, reactor)
    try:
        yield consumers[0].result
    except exceptions.HaltConsumer:
        assert len(messages_received) == 1
    except (defer.TimeoutError, defer.CancelledError):
        yield consumers[0].cancel()
        pytest.fail("Timeout reached without consumer receiving a message!")

    fm_logs = [
        r
        for r in caplog.records
        if r.name.startswith("fedora_messaging.") and r.levelname == "WARNING"
    ]
    expected_logs = [
        r.message
        for r in fm_logs
        if "Failed to declare queue or binding while registering" in r.message
    ]
    assert any("Unable to declare the queue object" in msg for msg in expected_logs)
    assert any("Unable to declare the binding object" in msg for msg in expected_logs)
