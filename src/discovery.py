"""
Node discovery using multicast.
"""

import socket
import threading
import time
import logging
from .message import Message, DISCOVERY

MULTICAST_GROUP = '224.1.1.1'
MULTICAST_PORT = 5007

class Discovery:
    def __init__(self, node_id: int, port: int, on_discover_callback, password: str, username: str):
        self.node_id = node_id
        self.port = port
        self.password = password
        self.username = username
        self.on_discover = on_discover_callback
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        self.sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 2)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)  # Allow multiple listeners
        self.running = False

    def start(self):
        self.running = True
        threading.Thread(target=self._listen, daemon=True).start()
        threading.Thread(target=self._announce, daemon=True).start()

    def stop(self):
        self.running = False
        self.sock.close()

    def _listen(self):
        self.sock.bind(('', MULTICAST_PORT))
        mreq = socket.inet_aton(MULTICAST_GROUP) + socket.inet_aton('0.0.0.0')
        self.sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
        logging.info(f"[DISCOVERY] Node {self.node_id} listening for discovery messages on multicast")
        while self.running:
            try:
                data, addr = self.sock.recvfrom(1024)
                msg = Message.from_json(data.decode())
                if msg.msg_type == DISCOVERY and msg.sender_id != self.node_id and msg.data.get('password') == self.password:
                    username = msg.data.get('username', f'Node{msg.sender_id}')
                    logging.info(f"[DISCOVERY] Discovered node {msg.sender_id} ({username}) at {addr}")
                    self.on_discover(msg.sender_id, addr[0], msg.data['port'], username)
            except:
                break

    def _announce(self):
        while self.running:
            msg = Message(DISCOVERY, self.node_id, time.time(), {'port': self.port, 'password': self.password, 'username': self.username})
            self.sock.sendto(msg.to_json().encode(), (MULTICAST_GROUP, MULTICAST_PORT))
            time.sleep(2)  # Announce every 2 seconds for faster discovery