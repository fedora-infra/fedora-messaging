# SPDX-FileCopyrightText: 2024 Red Hat, Inc
#
# SPDX-License-Identifier: GPL-2.0-or-later

"""The API for publishing messages and consuming from message queues."""

import inspect
import logging
from collections.abc import Generator
from typing import Any, cast, Optional, Union

import crochet
from twisted.internet import defer, interfaces, reactor, threads

from . import config, exceptions
from .message import (
    dumps,
    loads,
    Message,
    SERIALIZED_MESSAGE_SCHEMA,
    SEVERITIES,
)
from .signals import pre_publish_signal, publish_failed_signal, publish_signal
from .twisted import monitor, service
from .twisted.consumer import Consumer

_log = logging.getLogger(__name__)


__all__ = (
    "SERIALIZED_MESSAGE_SCHEMA",
    "SEVERITIES",
    "Consumer",
    "Message",
    "consume",
    "dumps",
    "loads",
    "pre_publish_signal",
    "publish",
    "publish_failed_signal",
    "publish_signal",
    "twisted_consume",
)


# The Twisted service that consumers are registered with.
_twisted_service: Union[service.FedoraMessagingServiceV2, None] = None
# The reactor trigger that stops the service above. Kept so it can be removed again:
# it holds a reference to the service, so dropping the global alone would leave a
# stale service to be stopped at reactor shutdown.
_shutdown_trigger: Union[tuple[Any, ...], None] = None


def _init_twisted_service() -> service.FedoraMessagingServiceV2:
    global _twisted_service, _shutdown_trigger
    if _twisted_service is not None:
        return _twisted_service

    _twisted_service = service.FedoraMessagingServiceV2(config.conf["amqp_url"])
    if config.conf["monitoring"]:
        monitor.monitor_service(
            _twisted_service,
            address=config.conf["monitoring"]["address"],
            port=config.conf["monitoring"]["port"],
        )

    # https://github.com/twisted/twisted/issues/9909
    cast(interfaces.IReactorCore, reactor).callWhenRunning(_twisted_service.startService)
    # Twisted is killing the underlying connection before stopService gets
    # called, so we need to add it as a pre-shutdown event to gracefully
    # finish up messages in progress.
    _shutdown_trigger = cast(interfaces.IReactorCore, reactor).addSystemEventTrigger(
        phase="before", eventType="shutdown", callable=_twisted_service.stopService
    )

    return _twisted_service


def _forget_twisted_service() -> "defer.Deferred[Any]":
    """Undo :func:`_init_twisted_service`: stop the service and drop it.

    Clearing the global on its own is not enough. The service is started through
    ``callWhenRunning`` and stopped through a reactor shutdown trigger, so a service
    that is merely dereferenced keeps running, and is torn down at reactor shutdown
    long after whoever created it has moved on. Tests that build a service need this
    so they do not leave one behind.

    Returns:
        A Deferred that fires once the service has finished stopping. Wait on it if
        you need the teardown to be complete before moving on.
    """
    global _twisted_service, _shutdown_trigger
    if _shutdown_trigger is not None:
        try:
            # Cast to Any rather than IReactorCore: zope.interface declares interface
            # methods without self, so a type checker reads removeSystemEventTrigger's
            # only parameter as self and the method as taking no arguments at all.
            cast(Any, reactor).removeSystemEventTrigger(_shutdown_trigger)
        except (KeyError, ValueError):
            # Already fired, or the reactor has been torn down under us.
            pass
        _shutdown_trigger = None
    stopping, _twisted_service = _twisted_service, None
    if stopping is None or not stopping.running:
        return defer.succeed(None)
    # Started by the callWhenRunning above, which cannot be unscheduled.
    return defer.maybeDeferred(stopping.stopService)


def _check_callback(callback: Union[type[object], config.CallbackType]) -> config.CallbackType:
    """
    Turns a callback that is potentially a class into a callable object.

    Args:
        callback: An object that might be a class, method, or function.
        if the object is a class, this creates an instance of it.

    Raises:
        ValueError: If an instance can't be created or it isn't a callable object.
        TypeError: If the class requires arguments to be instantiated.

    Returns:
        A callable object suitable for use as the consumer callback.
    """
    if inspect.isclass(callback):
        # If the callback is a class, create an instance of it first
        callback_object = callback()
        if not callable(callback_object):
            raise ValueError("Callback must be a class that implements __call__ or a function.")
    elif callable(callback):
        callback_object = callback
    else:
        raise ValueError("Callback must be a class that implements __call__ or a function.")

    return cast(config.CallbackType, callback_object)


def twisted_consume(
    callback: config.CallbackType,
    bindings: Optional[config.BindingsType] = None,
    queues: Optional[dict[str, config.QueueConfig]] = None,
) -> defer.Deferred[list[Consumer]]:
    """
    Start a consumer using the provided callback and run it using the Twisted
    event loop (reactor).

    .. note:: Callbacks run in a Twisted-managed thread pool using the
        :func:`twisted.internet.threads.deferToThread` API to avoid them blocking
        the event loop. If you wish to use Twisted APIs in your callback you must
        use the :func:`twisted.internet.threads.blockingCallFromThread` or
        :class:`twisted.internet.interfaces.IReactorFromThreads` APIs.

    This API expects the caller to start the reactor.

    Args:
        callback: A callable object that accepts one positional argument,
            a :class:`.Message` or a class object that implements the ``__call__``
            method. The class will be instantiated before use.
        bindings: Bindings to declare before consuming. This
            should be the same format as the :ref:`conf-bindings` configuration.
        queues: The queue to declare and consume from. Each key in this
            dictionary should be a queue name to declare, and each value should
            be a dictionary with the "durable", "auto_delete", "exclusive", and
            "arguments" keys.

    Raises:
        ValueError: If the callback, bindings, or queues are invalid.

    Returns:
        A deferred that fires with the list of one or more
        :class:`.Consumer` objects. Each consumer object has a
        :attr:`.Consumer.result` instance variable that is a Deferred that
        fires or errors when the consumer halts. Note that this API is
        meant to survive network problems, so consuming will continue until
        :meth:`.Consumer.cancel` is called or a fatal server error occurs.
        The deferred returned by this function may error back with a
        :class:`fedora_messaging.exceptions.BadDeclaration` if queues or
        bindings cannot be declared on the broker, a
        :class:`fedora_messaging.exceptions.PermissionException` if the user
        doesn't have access to the queue, or
        :class:`fedora_messaging.exceptions.ConnectionException` if the TLS
        or AMQP handshake fails.
    """
    if isinstance(bindings, dict):
        bindings = [bindings]
    if bindings is None:
        bindings = cast(config.BindingConfig, config.conf["bindings"] or [])
    else:
        try:
            config.validate_bindings(bindings)
        except exceptions.ConfigurationException as e:
            raise ValueError(e.message) from e

    if queues is None:
        queues = cast(dict[str, config.QueueConfig], config.conf["queues"])
    else:
        try:
            config.validate_queues(queues)
        except exceptions.ConfigurationException as e:
            raise ValueError(e.message) from e

    callback = _check_callback(callback)

    _twisted_service = _init_twisted_service()
    return _twisted_service.factory.consume(callback, bindings, queues)


@crochet.run_in_reactor
@defer.inlineCallbacks
def _twisted_consume_wrapper(
    callback: config.CallbackType,
    bindings: Optional[config.BindingsType],
    queues: Optional[dict[str, config.QueueConfig]],
) -> Generator[defer.Deferred[Any], Any, list[Consumer]]:
    """
    Wrap the :func:`twisted_consume` function for a synchronous API.

    Returns:
        Fires with the consumers once all consumers have halted
            or a consumer encounters an error.
    """
    consumers: list[Consumer] = yield twisted_consume(callback, bindings=bindings, queues=queues)
    try:
        yield defer.gatherResults([c.result for c in consumers])
    except defer.FirstError as e:
        e.subFailure.raiseException()
    return consumers


def consume(
    callback: config.CallbackType,
    bindings: Optional[config.BindingsType] = None,
    queues: Optional[dict[str, config.QueueConfig]] = None,
) -> None:
    """
    Start a message consumer that executes the provided callback when messages are
    received.

    This API is blocking and will not return until the process receives a signal
    from the operating system.

    .. warning:: This API is runs the callback in the IO loop thread. This means
        if your callback could run for a length of time near the heartbeat interval,
        which is likely on the order of 60 seconds, the broker will kill the TCP
        connection and the message will be re-delivered on start-up.

        For now, use the :func:`twisted_consume` API which runs the
        callback in a thread and continues to handle AMQP events while the
        callback runs if you have a long-running callback.

    The callback receives a single positional argument, the message:

    >>> from fedora_messaging import api
    >>> def my_callback(message):
    ...     print(message)
    >>> bindings = [{'exchange': 'amq.topic', 'queue': 'demo', 'routing_keys': ['#']}]
    >>> queues = {
    ...     "demo": {"durable": False, "auto_delete": True, "exclusive": True, "arguments": {}}
    ... }
    >>> api.consume(my_callback, bindings=bindings, queues=queues)

    If the bindings and queue arguments are not provided, they will be loaded from
    the configuration.

    For complete documentation on writing consumers, see the :ref:`consumers`
    documentation.

    Args:
        callback: A callable object that accepts one positional argument,
            a :class:`Message` or a class object that implements the ``__call__``
            method. The class will be instantiated before use.
        bindings: Bindings to declare before consuming. This
            should be the same format as the :ref:`conf-bindings` configuration.
        queues: The queue or queues to declare and consume from. This should be
            in the same format as the :ref:`conf-queues` configuration dictionary where
            each key is a queue name and each value is a dictionary of settings for that
            queue.

    Raises:
        fedora_messaging.exceptions.HaltConsumer: If the consumer requests that
            it be stopped.
        ValueError: If the consumer provides a callback that is not a class that
            implements __call__ and is not a function, if the bindings argument
            is not a dict or list of dicts with the proper keys, or if the queues
            argument isn't a dict with the proper keys.
    """
    crochet.setup()
    eventual_result = _twisted_consume_wrapper(callback, bindings, queues)
    try:
        # Waiting indefinitely on crochet is deprecated, but this is a common value
        # used in the code base which is equivalent to 68 years, which I believe to
        # be an acceptably long amount of time. If you hit this limit you
        # should know that I'll feel no sympathy for you as I'll almost
        # certainly be dead.
        eventual_result.wait(timeout=2**31)
    except (ValueError, exceptions.HaltConsumer, exceptions.RedeliveryLimitExceeded):
        raise
    except Exception:
        # https://crochet.readthedocs.io/en/stable/workarounds.html#missing-tracebacks
        failure = eventual_result.original_failure()
        if failure is not None:
            _log.error(
                "Consuming raised an unexpected error, please report a bug:\n%s",
                failure.getTraceback(),
            )
        else:  # pragma: no cover
            _log.exception("Unexpected exception type")
        raise


@defer.inlineCallbacks
def twisted_publish(
    message: Message, exchange: Optional[str] = None
) -> Generator[defer.Deferred[Any], Any, None]:
    """
    Publish messages via Twisted.

    If you are calling this method from a consumption callback, you should use
    :func:`twisted.internet.threads.blockingCallFromThread`. See:
    https://twisted.org/documents/16.3.0/core/howto/threading.html#invoking-twisted-from-other-threads

    Returns:
        A deferred that fires when a message has been published
            and confirmed by the broker.
    """
    if _twisted_service is None:
        raise RuntimeError("You must first initialize the Twisted service")
    if exchange is None:
        exchange = cast(str, config.conf["publish_exchange"])
    yield threads.deferToThread(pre_publish_signal.send, publish, message=message)
    try:
        yield _twisted_service.factory.publish(message, exchange=exchange)
        yield threads.deferToThread(publish_signal.send, publish, message=message)
    except Exception as e:
        yield threads.deferToThread(publish_failed_signal.send, publish, message=message, reason=e)
        raise


@crochet.run_in_reactor
@defer.inlineCallbacks
def _twisted_publish_wrapper(
    message: Message, exchange: Optional[str]
) -> Generator[defer.Deferred[None]]:
    """
    Wrapper to provide a synchronous API for publishing messages via Twisted.

    Returns:
        A deferred that fires when a message has been published
            and confirmed by the broker.
    """
    _init_twisted_service()
    try:
        yield twisted_publish(message, exchange)
    except defer.CancelledError:
        _log.debug("Canceled publish of %r to %s due to timeout", message, exchange)


def publish(message: Message, exchange: Optional[str] = None, timeout: int = 30) -> None:
    """
    Publish a message to an exchange.

    This is a synchronous call, meaning that when this function returns, an
    acknowledgment has been received from the message broker and you can be
    certain the message was published successfully.

    There are some cases where an error occurs despite your message being
    successfully published. For example, if a network partition occurs after
    the message is received by the broker. Therefore, you may publish duplicate
    messages. For complete details, see the :ref:`publishing` documentation.

    >>> from fedora_messaging import api
    >>> message = api.Message(body={'Hello': 'world'}, topic='Hi')
    >>> api.publish(message)

    If an attempt to publish fails because the broker rejects the message, it
    is not retried. Connection attempts to the broker can be configured using
    the "connection_attempts" and "retry_delay" options in the broker URL. See
    :class:`pika.connection.URLParameters` for details.

    Args:
        message: The message to publish.
        exchange: The name of the AMQP exchange to publish to; defaults to
            :ref:`conf-publish-exchange`
        timeout: The maximum time in seconds to wait before giving up attempting
            to publish the message. If the timeout is reached, a PublishTimeout exception
            is raised.

    Raises:
        fedora_messaging.exceptions.PublishReturned: Raised if the broker rejects the
            message.
        fedora_messaging.exceptions.PublishTimeout: Raised if the broker could not be
            contacted in the given timeout time.
        fedora_messaging.exceptions.PublishForbidden: Raised if the broker rejects the
            message because of permission issues.
        fedora_messaging.exceptions.ValidationError: Raised if the message
            fails validation with its JSON schema. This only depends on the
            message you are trying to send, the AMQP server is not involved.
    """
    crochet.setup()

    eventual_result = _twisted_publish_wrapper(message, exchange)
    try:
        eventual_result.wait(timeout=timeout)
    except crochet.TimeoutError as e:
        eventual_result.cancel()
        wrapper = exceptions.PublishTimeout(
            f"Publishing timed out after waiting {timeout} seconds."
        )
        raise wrapper from e
    except Exception:
        failure = eventual_result.original_failure()
        if failure is not None:
            _log.error(failure.getTraceback())
        else:  # pragma: no cover
            _log.exception("Unexpected exception type")
        raise
