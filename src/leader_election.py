"""
Leader election using Bully algorithm.
"""

import socket
import threading
import time
import logging
from .message import Message, ELECTION, COORDINATOR, OK

class LeaderElection:
    def __init__(self, node_id: int, nodes: dict, on_elected_callback):
        self.node_id = node_id
        self.nodes = nodes  # {id: (ip, port)}
        self.coordinator = None
        self.on_elected = on_elected_callback
        self.election_in_progress = False
        self.waiting_for_ok = False
        self.election_timer = None
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(('', 0))  # Bind to any port
        self.port = self.sock.getsockname()[1]
        self.running = False

    def start(self):
        self.running = True
        threading.Thread(target=self._listen, daemon=True).start()
        # Start election if no coordinator
        if not self.coordinator:
            self.start_election()

    def stop(self):
        self.running = False
        self.sock.close()

    def start_election(self):
        if self.election_in_progress:
            return
        self.election_in_progress = True
        logging.info(f"[LEADER ELECTION] Node {self.node_id} starting election")
        higher_nodes = [nid for nid in self.nodes if nid > self.node_id]
        if not higher_nodes:
            logging.info(f"[LEADER ELECTION] No higher nodes, Node {self.node_id} becomes coordinator")
            self.become_coordinator()
        else:
            logging.info(f"[LEADER ELECTION] Sending ELECTION to higher nodes: {higher_nodes}")
            self.waiting_for_ok = True
            self.election_timer = threading.Timer(5.0, self.on_election_timeout)
            self.election_timer.start()
            for nid in higher_nodes:
                msg = Message(ELECTION, self.node_id, time.time(), {})
                self._send_to_node(nid, msg)

    def on_election_timeout(self):
        if self.waiting_for_ok:
            logging.info(f"[LEADER ELECTION] Timeout waiting for OK, Node {self.node_id} becomes coordinator")
            self.become_coordinator()

    def _listen(self):
        while self.running:
            try:
                data, addr = self.sock.recvfrom(1024)
                msg = Message.from_json(data.decode())
                self._handle_message(msg)
            except:
                break

    def _handle_message(self, msg):
        if msg.msg_type == ELECTION:
            logging.info(f"[LEADER ELECTION] Node {self.node_id} received ELECTION from {msg.sender_id}, sending OK")
            # Send OK and start own election
            ok_msg = Message(OK, self.node_id, time.time(), {})
            self._send_to_node(msg.sender_id, ok_msg)
            if not self.election_in_progress:
                self.start_election()
        elif msg.msg_type == COORDINATOR:
            self.coordinator = msg.sender_id
            self.election_in_progress = False
            logging.info(f"[LEADER ELECTION] Node {self.node_id} acknowledges coordinator {self.coordinator}")
            self.on_elected(self.coordinator)
        elif msg.msg_type == OK:
            logging.info(f"[LEADER ELECTION] Node {self.node_id} received OK from {msg.sender_id} (higher node responded)")
            self.waiting_for_ok = False
            if self.election_timer:
                self.election_timer.cancel()

    def become_coordinator(self):
        self.coordinator = self.node_id
        self.election_in_progress = False
        self.waiting_for_ok = False
        if self.election_timer:
            self.election_timer.cancel()
        logging.info(f"[LEADER ELECTION] Node {self.node_id} is now the coordinator")
        # Announce to all
        logging.info(f"[LEADER ELECTION] Announcing COORDINATOR to all nodes: {list(self.nodes.keys())}")
        msg = Message(COORDINATOR, self.node_id, time.time(), {})
        for nid in self.nodes:
            if nid != self.node_id:
                self._send_to_node(nid, msg)
        self.on_elected(self.coordinator)

    def _send_to_node(self, node_id, msg):
        if node_id in self.nodes:
            ip, port = self.nodes[node_id]
            self.sock.sendto(msg.to_json().encode(), (ip, port))