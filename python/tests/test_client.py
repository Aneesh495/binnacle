import unittest
from unittest.mock import Mock, patch

from binnacle_client.client import BinnacleClient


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
