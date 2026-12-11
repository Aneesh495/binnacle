import unittest
from unittest.mock import Mock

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
