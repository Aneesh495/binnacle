"""
Binnacle Python SDK: Network Client
Thread-safe client implementation for interacting with Binnacle and standard MQTT brokers.
"""

import socket
import threading
import time
import struct
from typing import Callable, Optional, Dict, List, Tuple
from .protocol import (
    PacketType,
    ConnectPacket,
    PublishPacket,
    SubscribePacket,
    PingReqPacket,
    DisconnectPacket,
    decode_varint,
    decode_string,
)


def _matches_topic_filter(topic_filter: str, topic_levels: List[str]) -> bool:
    levels = topic_filter.split("/")
    if topic_levels[0].startswith("$") and levels[0] in ("+", "#"):
        return False
    for index, level in enumerate(levels):
        if level == "#" and index == len(levels) - 1:
            return True
        if index >= len(topic_levels):
            return False
        if level != "+" and level != topic_levels[index]:
            return False
    return len(topic_levels) == len(levels)


class BinnacleClient:
    """
    High-level client for Binnacle broker.
    Provides asynchronous event loops, background keepalives, and automatic message dispatch.
    """

    def __init__(
        self,
        client_id: str,
        host: str = "127.0.0.1",
        port: int = 1883,
        keep_alive: int = 60,
        username: Optional[str] = None,
        password: Optional[str] = None,
    ):
        self.client_id = client_id
        self.host = host
        self.port = port
        self.keep_alive = keep_alive
        self.username = username
        self.password = password

        self._sock: Optional[socket.socket] = None
        self._connected = False
        self._running = False
        self._rx_thread: Optional[threading.Thread] = None
        self._ping_thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._packet_id = 1
        self._callbacks: Dict[str, List[Callable[[str, bytes], None]]] = {}
        self._default_callback: Optional[Callable[[str, bytes], None]] = None

    def set_default_callback(self, cb: Callable[[str, bytes], None]) -> None:
        self._default_callback = cb

    def add_topic_callback(self, topic: str, cb: Callable[[str, bytes], None]) -> None:
        """Register a callback for an exact topic or an MQTT wildcard filter."""
        with self._lock:
            if topic not in self._callbacks:
                self._callbacks[topic] = []
            self._callbacks[topic].append(cb)

    def connect(self, timeout: float = 5.0) -> bool:
        """Establish TCP connection and perform MQTT CONNECT handshake."""
        with self._lock:
            if self._connected:
                return True

            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                sock.settimeout(timeout)
                sock.connect((self.host, self.port))
                self._sock = sock

                # Send CONNECT packet
                pkt = ConnectPacket(
                    client_id=self.client_id,
                    keep_alive=self.keep_alive,
                    clean_start=True,
                    username=self.username,
                    password=self.password,
                )
                self._sock.sendall(pkt.serialize())

                # Read CONNACK
                header_byte = self._sock.recv(1)
                if not header_byte:
                    raise ConnectionError("Server closed connection during handshake")

                pkt_type = header_byte[0] >> 4
                if pkt_type != PacketType.CONNACK:
                    raise ConnectionError(f"Expected CONNACK, received packet type {pkt_type}")

                # Read remaining length
                rem_len_buf = bytearray()
                while True:
                    b = self._sock.recv(1)
                    if not b:
                        raise ConnectionError("Server closed connection during CONNACK length")
                    rem_len_buf.extend(b)
                    if (b[0] & 0x80) == 0:
                        break

                rem_len, _ = decode_varint(bytes(rem_len_buf))
                connack_body = self._recv_exact(rem_len)
                if len(connack_body) < 2:
                    raise ConnectionError("Truncated CONNACK packet")

                # Check reason code (offset 1 in MQTT 5)
                reason_code = connack_body[1]
                if reason_code != 0:
                    raise ConnectionRefusedError(f"CONNACK rejected with reason code {reason_code}")

                sock.settimeout(None)
            except Exception:
                self._sock = None
                try:
                    sock.close()
                except OSError:
                    pass
                raise

            self._connected = True
            self._running = True

            # Start RX and ping threads
            self._rx_thread = threading.Thread(target=self._read_loop, args=(sock,), daemon=True)
            self._rx_thread.start()

            if self.keep_alive > 0:
                self._ping_thread = threading.Thread(target=self._keepalive_loop, args=(sock,), daemon=True)
                self._ping_thread.start()

            return True

    def _recv_exact(self, length: int, sock: Optional[socket.socket] = None) -> bytes:
        source = self._sock if sock is None else sock
        data = bytearray()
        while len(data) < length:
            chunk = source.recv(length - len(data))
            if not chunk:
                raise ConnectionError("Connection lost while reading data")
            data.extend(chunk)
        return bytes(data)

    def publish(
        self,
        topic: str,
        payload: bytes,
        qos: int = 0,
        retain: bool = False,
    ) -> int:
        """Publish payload to topic."""
        if not isinstance(qos, int) or qos not in (0, 1, 2):
            raise ValueError("QoS must be 0, 1, or 2")
        with self._lock:
            if not self._connected or not self._sock:
                raise ConnectionError("Client is not connected")

            pid = 0
            if qos > 0:
                pid = self._packet_id
                self._packet_id = (self._packet_id % 65535) + 1

            pkt = PublishPacket(
                topic=topic,
                payload=payload,
                qos=qos,
                retain=retain,
                packet_id=pid,
            )
            self._sock.sendall(pkt.serialize())
            return pid

    def subscribe(self, topic: str, qos: int = 0) -> int:
        """Subscribe to topic filter."""
        if not isinstance(qos, int) or qos not in (0, 1, 2):
            raise ValueError("QoS must be 0, 1, or 2")
        with self._lock:
            if not self._connected or not self._sock:
                raise ConnectionError("Client is not connected")

            pid = self._packet_id
            self._packet_id = (self._packet_id % 65535) + 1

            pkt = SubscribePacket(packet_id=pid, topics=[(topic, qos)])
            self._sock.sendall(pkt.serialize())
            return pid

    def disconnect(self) -> None:
        """Gracefully disconnect from broker."""
        self._running = False
        with self._lock:
            if self._connected and self._sock:
                try:
                    pkt = DisconnectPacket(0)
                    self._sock.sendall(pkt.serialize())
                except OSError:
                    # The broker may have already closed its end.
                    pass
                finally:
                    try:
                        self._sock.close()
                    except OSError:
                        pass
                    finally:
                        self._connected = False
                        self._sock = None

    def _read_loop(self, sock: Optional[socket.socket] = None) -> None:
        """Background listener reading inbound packets."""
        if sock is None:
            sock = self._sock
        if sock is None:
            return
        try:
            while self._running and self._sock is sock:
                header_byte = sock.recv(1)
                if not header_byte:
                    break

                pkt_type = header_byte[0] >> 4
                flags = header_byte[0] & 0x0F

                # Read remaining length
                rem_len_buf = bytearray()
                while True:
                    b = sock.recv(1)
                    if not b:
                        return
                    rem_len_buf.extend(b)
                    if (b[0] & 0x80) == 0:
                        break

                rem_len, _ = decode_varint(bytes(rem_len_buf))
                body = self._recv_exact(rem_len, sock)

                if pkt_type == PacketType.PUBLISH:
                    packet_id = self._handle_publish(flags, body)
                    if packet_id is not None:
                        # A callback may disconnect or reconnect the client.
                        # Only acknowledge on the connection that received it.
                        with self._lock:
                            if self._sock is sock and self._connected and self._running:
                                sock.sendall(struct.pack("!BBH", PacketType.PUBACK << 4, 2, packet_id))
                elif pkt_type == PacketType.PINGRESP:
                    pass  # Heartbeat ack received
                elif pkt_type == PacketType.SUBACK:
                    pass  # Subscription confirmed
                elif pkt_type == PacketType.PUBACK:
                    pass  # QoS 1 Publish ack received

        except Exception:
            pass
        finally:
            with self._lock:
                if self._sock is sock:
                    self._connected = self._running = False
                    self._sock = None
                    try:
                        sock.close()
                    except OSError:
                        pass

    def _handle_publish(self, flags: int, body: bytes) -> Optional[int]:
        """Dispatch an inbound PUBLISH and return its QoS 1 acknowledgement ID."""
        qos = (flags >> 1) & 0x03
        offset = 0

        topic, consumed = decode_string(body, offset)
        offset += consumed

        packet_id = None
        if qos > 0:
            if offset + 2 > len(body):
                raise ValueError("Truncated PUBLISH packet identifier")
            packet_id = struct.unpack_from("!H", body, offset)[0]
            if packet_id == 0:
                raise ValueError("Invalid PUBLISH packet identifier")
            offset += 2

        # CONNECT negotiates MQTT 5: even empty properties have a length byte.
        props_len, c = decode_varint(body, offset)
        offset += c + props_len
        if offset > len(body):
            raise ValueError("Truncated PUBLISH properties")

        payload = body[offset:]

        # Dispatch callbacks
        topic_levels = topic.split("/")
        with self._lock:
            matched_cbs = list(self._callbacks.get(topic, ()))
            for topic_filter, callbacks in self._callbacks.items():
                if topic_filter == topic or not ("+" in topic_filter or "#" in topic_filter):
                    continue
                if _matches_topic_filter(topic_filter, topic_levels):
                    matched_cbs.extend(callbacks)
            def_cb = self._default_callback

        for cb in matched_cbs:
            try:
                cb(topic, payload)
            except Exception:
                pass

        if not matched_cbs and def_cb:
            try:
                def_cb(topic, payload)
            except Exception:
                pass

        # MQTT 5 section 3.4.2: success with no properties uses Remaining
        # Length 2 and the received packet identifier. QoS 2 is separate.
        return packet_id if qos == 1 else None

    def _keepalive_loop(self, sock: Optional[socket.socket] = None) -> None:
        """Send keepalives only for the connection that started this worker."""
        if sock is None:
            sock = self._sock
        if sock is None:
            return
        interval = max(1, self.keep_alive // 2)
        while self._running:
            time.sleep(interval)
            with self._lock:
                if not self._running or not self._connected or self._sock is not sock:
                    break
                try:
                    pkt = PingReqPacket()
                    sock.sendall(pkt.serialize())
                except Exception:
                    break
