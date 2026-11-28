"""pika-backed transport: the profile that provides real delivery guarantees.

Two threading rules come from pika itself and are repeated here on purpose:
connections are not thread-safe, so the publisher owns its connection under a
lock and every consumer runs its own connection in its own thread.
"""

from __future__ import annotations

import logging
import threading

import pika
from pika.adapters.blocking_connection import BlockingChannel

from src.common.transport.base import (
    DEFAULT_EXCHANGE,
    MESSAGE_DELIVERY_MODE,
    QUEUE_DURABLE,
    RECONNECT_DELAY_INITIAL,
    RECONNECT_DELAY_MAX,
    MessageHandler,
    routing_key,
)

logger = logging.getLogger(__name__)


class RabbitTransport:
    """Publishes and consumes over AMQP 0-9-1 using blocking pika connections."""

    def __init__(self, url: str) -> None:
        self._url = url
        self._publisher_lock = threading.Lock()
        self._publisher_connection: pika.BlockingConnection | None = None
        self._publisher_channel: BlockingChannel | None = None
        self._consumers: list[pika.BlockingConnection] = []
        self._consumer_lock = threading.Lock()
        self._closed = False
        self._stop_event = threading.Event()

    # -- publisher -------------------------------------------------------

    def _open_publisher(self) -> BlockingChannel:
        connection = pika.BlockingConnection(pika.URLParameters(self._url))
        self._publisher_connection = connection
        self._publisher_channel = connection.channel()
        return self._publisher_channel

    def _drop_publisher(self) -> None:
        if self._publisher_connection is not None:
            try:
                self._publisher_connection.close()
            except Exception:  # noqa: BLE001 - the connection may already be gone
                logger.debug("publisher connection close failed", exc_info=True)
        self._publisher_connection = None
        self._publisher_channel = None

    def _publish_once(self, queue: str, payload: bytes) -> None:
        channel = self._publisher_channel or self._open_publisher()
        channel.queue_declare(queue=queue, durable=QUEUE_DURABLE)
        channel.basic_publish(
            exchange=DEFAULT_EXCHANGE,
            routing_key=routing_key(queue),
            body=payload,
            properties=pika.BasicProperties(delivery_mode=MESSAGE_DELIVERY_MODE),
        )

    def publish(self, queue: str, payload: bytes) -> None:
        if self._closed:
            raise RuntimeError("rabbit transport is closed")
        with self._publisher_lock:
            try:
                self._publish_once(queue, payload)
            except pika.exceptions.AMQPError:
                logger.warning("publish to %r failed, reconnecting once", queue, exc_info=True)
                self._drop_publisher()
                self._publish_once(queue, payload)

    # -- consumer --------------------------------------------------------

    def _discard_consumer(self, connection: pika.BlockingConnection) -> None:
        with self._consumer_lock:
            if connection in self._consumers:
                self._consumers.remove(connection)
        try:
            connection.close()
        except Exception:  # noqa: BLE001 - the connection may already be gone
            logger.debug("consumer connection close failed", exc_info=True)

    def _consumer_loop(self, queue: str, handler: MessageHandler) -> None:
        """Consume ``queue``, reconnecting with backoff on connection loss.

        Reconnecting is the consumer's job: a broker that is not ready yet
        (the startup race) or a dropped connection must not leave the thread
        dead while the process keeps running.
        """

        def on_message(
            ch: BlockingChannel,
            method: pika.spec.Basic.Deliver,
            properties: pika.spec.BasicProperties,
            body: bytes,
        ) -> None:
            try:
                handler(body)
            except Exception:
                logger.exception("handler failed; nacking message with requeue")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            else:
                ch.basic_ack(delivery_tag=method.delivery_tag)

        delay = RECONNECT_DELAY_INITIAL
        while not self._closed:
            connection: pika.BlockingConnection | None = None
            try:
                connection = pika.BlockingConnection(pika.URLParameters(self._url))
                with self._consumer_lock:
                    self._consumers.append(connection)
                channel = connection.channel()
                channel.queue_declare(queue=queue, durable=QUEUE_DURABLE)
                channel.basic_consume(queue=queue, on_message_callback=on_message)
                delay = RECONNECT_DELAY_INITIAL
                channel.start_consuming()
            except (
                pika.exceptions.AMQPConnectionError,
                pika.exceptions.ConnectionWrongStateError,
                OSError,  # socket.gaierror when the broker hostname does not resolve
            ):
                if self._closed:
                    break
                logger.warning(
                    "consumer for %r lost the broker, retrying in %.1fs",
                    queue,
                    delay,
                    exc_info=True,
                )
            finally:
                if connection is not None:
                    self._discard_consumer(connection)
            if self._closed:
                break
            if self._stop_event.wait(delay):
                break
            delay = min(delay * 2, RECONNECT_DELAY_MAX)

    def consume(self, queue: str, handler: MessageHandler) -> None:
        if self._closed:
            raise RuntimeError("rabbit transport is closed")
        thread = threading.Thread(
            target=self._consumer_loop,
            args=(queue, handler),
            name=f"rabbit-{queue}",
            daemon=True,
        )
        thread.start()

    # -- shutdown --------------------------------------------------------

    def close(self) -> None:
        self._closed = True
        self._stop_event.set()
        with self._consumer_lock:
            consumers = list(self._consumers)
        for connection in consumers:
            try:
                connection.add_callback_threadsafe(connection.close)
            except Exception:  # noqa: BLE001 - already closed or mid-shutdown
                logger.debug("consumer connection close skipped", exc_info=True)
        with self._publisher_lock:
            self._drop_publisher()
