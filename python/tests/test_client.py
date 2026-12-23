import unittest
from unittest.mock import Mock, patch

from binnacle_client.client import BinnacleClient


class ProtocolOffsetTests(unittest.TestCase):
    def test_invalid_offsets_cannot_read_from_end_or_coerce(self):
        from binnacle_client.protocol import decode_string, decode_varint, encode_string
        for decode, data in ((decode_varint, b"\x00\x01"), (decode_string, encode_string("x"))):
            for offset in (-1, True, 0.5, len(data) + 1):
                with self.subTest(decode=decode.__name__, offset=offset), self.assertRaises(ValueError):
                    decode(data, offset)
        self.assertEqual(decode_varint(b"prefix\x80\x01", 6), (128, 2))
        self.assertEqual(decode_string(b"prefix" + encode_string("test"), 6), ("test", 6))


class DisconnectTests(unittest.TestCase):
    def test_peer_disconnect_does_not_prevent_closing_local_socket(self):
        client = BinnacleClient("localhost")
        sock = Mock()
        sock.sendall.side_effect = BrokenPipeError("peer closed")
        client._sock = sock
        client._connected = True
        client._running = True

        client.disconnect()
        client.disconnect()

        sock.sendall.assert_called_once()
        sock.close.assert_called_once()
        self.assertFalse(client._connected)
        self.assertFalse(client._running)
        self.assertIsNone(client._sock)


class ConnectTests(unittest.TestCase):
    def test_connection_refusal_closes_the_unassigned_socket(self):
        client = BinnacleClient("fixture")
        first_error = ConnectionRefusedError("broker unavailable")
        failed = Mock()
        failed.connect.side_effect = first_error
        with patch("binnacle_client.client.socket.socket", return_value=failed):
            with self.assertRaises(ConnectionRefusedError) as caught:
                client.connect()
        self.assertIs(caught.exception, first_error)
        failed.close.assert_called_once_with()
        self.assertIsNone(client._sock)
        self.assertFalse(client._connected)

    def test_handshake_send_failure_releases_the_socket(self):
        client = BinnacleClient("fixture", keep_alive=0)
        failed = Mock()
        original = BrokenPipeError("peer disconnected before CONNECT")
        failed.sendall.side_effect = original
        with patch("binnacle_client.client.socket.socket", return_value=failed):
            with self.assertRaises(BrokenPipeError) as caught:
                client.connect()
        self.assertIs(caught.exception, original)
        failed.close.assert_called_once_with()
        self.assertIsNone(client._sock)
        self.assertFalse(client._connected)
        self.assertFalse(client._running)

    def test_eof_before_handshake_ack_releases_the_socket(self):
        client = BinnacleClient("fixture", keep_alive=0)
        closed = Mock()
        closed.recv.return_value = b""
        with patch("binnacle_client.client.socket.socket", return_value=closed):
            with self.assertRaisesRegex(ConnectionError, "closed connection during handshake"):
                client.connect()
        closed.close.assert_called_once_with()
        self.assertIsNone(client._sock)
        self.assertFalse(client._connected)


    def test_broker_eof_during_connack_length_closes_socket(self):
        for reads in ([b"\x20", b""], [b"\x20", b"\x80", b""]):
            with self.subTest(reads=reads):
                client = BinnacleClient("fixture", keep_alive=0)
                dropped = Mock()
                dropped.recv.side_effect = reads
                with patch("binnacle_client.client.socket.socket", return_value=dropped):
                    with self.assertRaisesRegex(ConnectionError, "CONNACK length"):
                        client.connect()
                dropped.close.assert_called_once_with()
                self.assertIsNone(client._sock)
                self.assertFalse(client._connected)


class ReaderTeardownTests(unittest.TestCase):
    def test_normal_broker_eof_releases_active_socket(self):
        client = BinnacleClient("fixture")
        ended = Mock()
        ended.recv.return_value = b""
        client._sock = ended
        client._connected = client._running = True

        client._read_loop()

        ended.close.assert_called_once_with()
        self.assertIsNone(client._sock)
        self.assertFalse(client._connected)
        self.assertFalse(client._running)

    def test_finishing_old_read_does_not_clear_replacement_connection(self):
        client = BinnacleClient("fixture")
        previous, replacement = Mock(), Mock()
        client._sock = previous
        client._connected = client._running = True

        def finish_previous_read(size):
            client.disconnect()
            client._sock = replacement
            client._connected = client._running = True
            return b""

        previous.recv.side_effect = finish_previous_read
        client._read_loop()

        previous.close.assert_called_once_with()
        replacement.close.assert_not_called()
        self.assertIs(client._sock, replacement)
        self.assertTrue(client._connected)
        self.assertTrue(client._running)


class KeepaliveTests(unittest.TestCase):
    def test_old_keepalive_does_not_ping_replacement_connection(self):
        client = BinnacleClient("fixture", keep_alive=20)
        previous, replacement = Mock(), Mock()
        client._sock = previous
        client._connected = client._running = True

        def clock_tick(_):
            client._sock = replacement
            replacement.sendall.side_effect = BrokenPipeError("stop stale loop")

        with patch("binnacle_client.client.time.sleep", side_effect=clock_tick):
            client._keepalive_loop()

        replacement.sendall.assert_not_called()
        previous.sendall.assert_not_called()
        self.assertIs(client._sock, replacement)
        self.assertTrue(client._connected)


class PublishCallbackTests(unittest.TestCase):
    @staticmethod
    def deliver(client, topic):
        from binnacle_client.protocol import encode_string

        client._handle_publish(0, encode_string(topic) + b"\x00payload")

    def test_exact_and_wildcard_callbacks_receive_the_same_message(self):
        client = BinnacleClient("fixture")
        exact, single, multi, default = Mock(), Mock(), Mock(), Mock()
        client.add_topic_callback("devices/a/temp", exact)
        client.add_topic_callback("devices/+/temp", single)
        client.add_topic_callback("devices/#", multi)
        client.set_default_callback(default)
        self.deliver(client, "devices/a/temp")
        for callback in (exact, single, multi):
            callback.assert_called_once_with("devices/a/temp", b"payload")
        default.assert_not_called()

    def test_wildcard_level_boundaries_and_system_topics(self):
        client = BinnacleClient("fixture")
        parent, single, generic, system = Mock(), Mock(), Mock(), Mock()
        client.add_topic_callback("devices/#", parent)
        client.add_topic_callback("devices/+", single)
        client.add_topic_callback("#", generic)
        client.add_topic_callback("$SYS/#", system)
        self.deliver(client, "devices")
        parent.assert_called_once_with("devices", b"payload")
        single.assert_not_called()
        self.deliver(client, "devices/")
        single.assert_called_once_with("devices/", b"payload")
        self.deliver(client, "$SYS/broker")
        system.assert_called_once_with("$SYS/broker", b"payload")
        self.assertEqual(generic.call_count, 2)


class OutgoingQosTests(unittest.TestCase):
    def test_invalid_qos_is_not_serialized_or_assigned_a_packet_id(self):
        client = BinnacleClient("fixture")
        sock = Mock()
        client._sock = sock
        client._connected = True
        for call in (lambda qos: client.publish("readings", b"sample", qos=qos),
                     lambda qos: client.subscribe("readings", qos=qos)):
            for qos in (-1, 3, 4):
                with self.subTest(qos=qos):
                    with self.assertRaisesRegex(ValueError, "QoS must be 0, 1, or 2"):
                        call(qos)
        sock.sendall.assert_not_called()
        self.assertEqual(client.publish("readings", b"sample", qos=0), 0)
        self.assertEqual(client.publish("readings", b"sample", qos=1), 1)
        self.assertEqual(client.subscribe("readings", qos=2), 2)
        self.assertEqual(sock.sendall.call_count, 3)


class InboundQosTests(unittest.TestCase):
    def test_qos1_publish_sends_matching_ack_on_receiving_socket(self):
        import socket
        import threading
        from binnacle_client.protocol import PublishPacket

        client = BinnacleClient("fixture")
        delivered = threading.Event()
        payloads = []
        def callback(topic, payload):
            payloads.append((topic, payload))
            delivered.set()
        client.set_default_callback(callback)
        local, peer = socket.socketpair()
        peer.settimeout(1.0)
        client._sock = local
        client._running = client._connected = True
        thread = threading.Thread(target=client._read_loop, args=(local,))
        thread.start()
        try:
            peer.sendall(PublishPacket("readings", b"7", qos=1, packet_id=17).serialize())
            self.assertTrue(delivered.wait(1.0))
            ack = bytearray()
            while len(ack) < 4:
                chunk = peer.recv(4 - len(ack))
                self.assertTrue(chunk)
                ack.extend(chunk)
            self.assertEqual(bytes(ack), b"\x40\x02\x00\x11")
            self.assertEqual(payloads, [("readings", b"7")])
        finally:
            peer.close()
            thread.join(timeout=2)
            local.close()
            self.assertFalse(thread.is_alive())

    def test_qos0_does_not_send_ack(self):
        import socket
        import threading
        from binnacle_client.protocol import PublishPacket

        client = BinnacleClient("fixture")
        delivered = threading.Event()
        client.set_default_callback(lambda *_: delivered.set())
        local, peer = socket.socketpair()
        peer.settimeout(0.15)
        client._sock = local
        client._running = client._connected = True
        thread = threading.Thread(target=client._read_loop, args=(local,))
        thread.start()
        try:
            peer.sendall(PublishPacket("readings", b"7", qos=0).serialize())
            self.assertTrue(delivered.wait(1.0))
            with self.assertRaises(socket.timeout):
                peer.recv(1)
        finally:
            peer.close()
            thread.join(timeout=2)
            local.close()
            self.assertFalse(thread.is_alive())

    def test_qos1_callback_reconnect_does_not_ack_on_replacement(self):
        from binnacle_client.protocol import PublishPacket

        client = BinnacleClient("fixture")
        previous, replacement = Mock(), Mock()
        packet = PublishPacket("readings", b"7", qos=1, packet_id=17).serialize()
        previous.recv.side_effect = [packet[:1], packet[1:2], packet[2:]]
        client._sock = previous
        client._running = client._connected = True
        def replace(*_):
            client._sock = replacement
        client.set_default_callback(replace)

        client._read_loop(previous)
        previous.sendall.assert_not_called()
        replacement.sendall.assert_not_called()
        self.assertIs(client._sock, replacement)
        self.assertTrue(client._connected)
