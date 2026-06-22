"""Network transport abstraction for hub."""

import logging
import asyncio
import socket

from .errors import NotConnectedException

_LOGGER = logging.getLogger(__name__)


class HubTransportBase(asyncio.Protocol):
    """Base class for Hub transport implementations."""

    def __init__(self):
        """Constructor for the base transport class."""
        self.transport = None

    def connection_made(self, transport):
        """Called when a connection is made."""
        _LOGGER.debug("Connection established")
        self.transport = transport

    def error_received(self, exc):
        """Called when an error is received."""
        _LOGGER.error("Error received: %s", exc)

    def connection_lost(self, exc):
        """Called when a connection is lost."""
        _LOGGER.debug("Socket closed")


class HubTransportUdp(HubTransportBase):
    """UDP Based Hub transport."""

    def __init__(self, host=None, port=12414):
        """Constructor for UDP transport class."""
        self.host = host
        self.port = port
        self.transport = None
        self.protocol = None
        self.is_udp = True
        self.receive_queue = asyncio.Queue()
        super().__init__()

    async def connect(self, host=None):
        """Initialise connection."""
        if host:
            self.host = host

        loop = asyncio.get_event_loop()
        self.transport, self.protocol = await loop.create_datagram_endpoint(
            lambda: self,
            remote_addr=(self.host, self.port),
        )

    async def close(self):
        """Close the connection."""
        self.transport.close()
        _LOGGER.debug("UDP connection closed")

    def send(self, buffer):
        """Abstraction of the underlying transport to send a buffer."""
        self.transport.sendto(buffer, (self.host, self.port))

    async def receive(self):
        """Abstraction of the underlying transport to receive."""
        return await self.receive_queue.get()

    def datagram_received(self, data, addr):
        """Callback for a received datagram, enqueue it."""
        _LOGGER.debug("UDP datagram received")
        self.receive_queue.put_nowait((data, addr))


class HubTransportUdpBroadcast(HubTransportUdp):
    """UDP Based Hub transport."""

    async def connect(self, host="255.255.255.255"):
        """Init connection."""
        if host:
            self.host = host
        addrinfo = socket.getaddrinfo(self.host, None)[0]
        sock = socket.socket(addrinfo[0], socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)

        sock.sendto(b"0", ("<broadcast>", 1500))

        loop = asyncio.get_event_loop()
        self.transport, self.protocol = await loop.create_datagram_endpoint(
            lambda: self,
            sock=sock,
        )


class HubTransportTcp(HubTransportBase):
    """TCP based Hub transport."""

    def __init__(self, host=None):
        """TCP Transport constructor."""
        self.host = host
        self.port = 12416

        self.reader = None
        self.writer = None
        self.transport = None
        self.protocol = None
        self.is_udp = False
        self.connect_task = None
        super().__init__()

    async def do_connection(self):
        """Try and establish a TCP connection."""
        loop = asyncio.get_event_loop()
        self.reader = asyncio.StreamReader(loop=loop)
        self.protocol = asyncio.StreamReaderProtocol(self.reader, loop=loop)

        try:
            self.transport, _ = await loop.create_connection(
                lambda: self, self.host, self.port
            )

            sock = self.transport.get_extra_info('socket')
            if sock:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                try:
                    sock.setsockopt(socket.SOL_TCP, socket.TCP_KEEPIDLE, 60)
                    sock.setsockopt(socket.SOL_TCP, socket.TCP_KEEPINTVL, 10)
                    sock.setsockopt(socket.SOL_TCP, socket.TCP_KEEPCNT, 3)
                    _LOGGER.debug(f"{self.host}: TCP keepalive enabled")
                except (AttributeError, OSError):
                    _LOGGER.debug(f"{self.host}: TCP keepalive options not available")

            self.writer = asyncio.StreamWriter(
                self.transport, self.protocol, self.reader, loop
            )
        except Exception:
            self.reader = None
            self.protocol = None
            self.transport = None
            raise

    async def connect(self, host=None):
        """Init connection."""
        if host:
            self.host = host

        if self.writer:
            _LOGGER.debug(f"{self.host}: Stale writer found, cleaning up.")
            await self.close()

        if self.connect_task and not self.connect_task.done():
            _LOGGER.debug(f"{self.host}: Already connecting, waiting...")
            await self.connect_task
        else:
            self.connect_task = asyncio.create_task(self.do_connection())
            try:
                await self.connect_task
            except (TimeoutError, OSError):
                self.connect_task = None
                raise
            except Exception:
                self.connect_task = None
                raise

    async def close(self):
        """Close the connection."""
        try:
            if self.writer:
                self.writer.close()
                try:
                    await asyncio.wait_for(self.writer.wait_closed(), timeout=2.0)
                    _LOGGER.debug(f"{self.host}: TCP buffer cleared.")
                except (OSError, asyncio.TimeoutError) as inst:
                    _LOGGER.debug(f"{self.host}: Error closing writer: {inst}")
        except Exception as inst:
            _LOGGER.warning(f"{self.host}: Error closing writer cleanly: {inst}")
        finally:
            self.writer = None

        try:
            if self.transport:
                self.transport.close()
                _LOGGER.debug(f"{self.host}: TCP connection closed.")
            elif self.connect_task and not self.connect_task.done():
                self.connect_task.cancel()
            else:
                _LOGGER.debug(f"{self.host}: Not connected")
        except (OSError, asyncio.TimeoutError) as inst:
            _LOGGER.debug(f"{self.host}: Error closing TCP socket: {inst}")
        except Exception as inst:
            _LOGGER.warning(f"{self.host}: Error closing TCP socket cleanly: {inst}")

    def send(self, buffer):
        """Abstraction of the underlying transport to send a buffer."""
        if not self.writer or self.writer.is_closing():
            raise NotConnectedException
        self.writer.write(buffer)

    async def receive(self):
        """Receive from stream."""
        if self.writer.is_closing():
            raise NotConnectedException
        data = await self.reader.read(65535)
        if not data:
            raise NotConnectedException
        return data

    def data_received(self, data):
        """Callback when data has been received."""
        self.protocol.data_received(data)

    def connection_made(self, transport):
        """Callback when a connection has been made."""
        self.protocol.connection_made(transport)
        super().connection_made(transport)

    def connection_lost(self, exc):
        """Callback when a connection is lost."""
        self.writer = None
        self.transport = None
        self.protocol.connection_lost(exc)
        super().connection_lost(exc)
