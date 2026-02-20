"""
Main Node class for the distributed chat system.
"""

import socket
import threading
import time
import logging
from .discovery import Discovery
from .leader_election import LeaderElection
from .message import Message, HEARTBEAT, CHAT, ACK, HISTORY

class Node:
    def __init__(self, node_id: int, port: int, mode: str, password: str, username: str):
        self.node_id = node_id
        self.port = port
        self.mode = mode
        self.password = password
        self.username = username
        self.nodes = {}  # {id: (ip, port)}
        self.usernames = {self.node_id: self.username}  # {id: username}
        self.disconnected = {}  # {id: (username, disconnect_time)}
        self.seen_message_ids = set()  # For deduplicating history
        self.coordinator = None
        self.vector_clock = {self.node_id: 0}  # For causal ordering
        self.messages = []  # For ordering
        self.last_seen = {}  # For fault tolerance
        self.sock_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock_udp.bind(('', port))
        self.discovery = Discovery(node_id, port, self.on_discover, self.password, self.username)
        self.election = None
        self.running = False
        self.heartbeat_thread = None
        self.failure_check_thread = None
        self.gui = None

    def start(self):
        self.running = True
        logging.info(f"Starting node {self.node_id} (username: {self.username}) on port {self.port}")
        self.discovery.start()
        self.election = LeaderElection(self.node_id, self.nodes, self.on_elected)
        self.election.start()
        threading.Thread(target=self._udp_listen, daemon=True).start()
        self._start_heartbeat()
        self._start_failure_check()
        # Keep running
        try:
            while self.running:
                time.sleep(1)
        except KeyboardInterrupt:
            self.stop()

    def stop(self):
        self.running = False
        self.discovery.stop()
        if self.election:
            self.election.stop()
        self.sock_udp.close()
        logging.info(f"Node {self.node_id} stopped")

    def on_discover(self, node_id, ip, port, username):
        if node_id not in self.nodes:
            self.nodes[node_id] = (ip, port)
            self.vector_clock[node_id] = 0  # Initialize vector clock for new node
            self.last_seen[node_id] = time.time()  # Initialize last seen
            self.usernames[node_id] = username
            node_list = sorted(self.nodes.keys())
            logging.info(f"Added node {node_id} ({username}) to group view. Known nodes: {node_list}")
            self._display_system_message(f"Participant {username} has joined")
            # Send current coordinator to new node
            if self.coordinator is not None:
                msg = Message(COORDINATOR, self.coordinator, time.time(), {})
                self._send_udp(node_id, msg)
            # Send chat history to reconnected node with same username
            if node_id in self.disconnected and self.disconnected[node_id][0] == username:
                if self.messages:
                    recent = [m for m in self.messages[-10:] if m.msg_type == CHAT]  # last 10 chat messages
                    history_data = [{'type': m.msg_type, 'sender': m.sender_id, 'timestamp': m.timestamp, 'data': m.data} for m in recent]
                    hist_msg = Message(HISTORY, self.node_id, time.time(), {'history': history_data})
                    self._send_udp(node_id, hist_msg)
                del self.disconnected[node_id]
            # Update election nodes
            if self.election:
                self.election.nodes = self.nodes
            # Trigger election if discovered higher node
            if nid > self.node_id and (self.coordinator is None or nid > self.coordinator) and not self.election.election_in_progress:
                logging.info(f"[SETUP] Discovered higher node {nid}, triggering election")
                self.election.start_election()
            self._update_status()

    def on_elected(self, coordinator_id):
        self.coordinator = coordinator_id
        logging.info(f"Coordinator elected: {coordinator_id}")
        self._update_status()

    def _udp_listen(self):
        while self.running:
            try:
                data, addr = self.sock_udp.recvfrom(1024)
                msg = Message.from_json(data.decode())
                self._handle_udp_message(msg, addr)
            except Exception as e:
                logging.error(f"UDP listener error: {e}", exc_info=True)
                continue

    def _handle_udp_message(self, msg, addr):
        try:
            if msg.msg_type == HEARTBEAT:
                self.last_seen[msg.sender_id] = time.time()
                logging.debug(f"[HB] Heartbeat from {msg.sender_id}")
            elif msg.msg_type == CHAT:
                self._handle_chat_message(msg)
            elif msg.msg_type == ACK:
                logging.info(f"ACK received from {msg.sender_id} for {msg.data.get('msg_id')}")
            elif msg.msg_type == HISTORY:
                self._handle_history_message(msg)
        except Exception as e:
            logging.error(f"Error handling UDP message: {e}", exc_info=True)
        # Election messages handled in LeaderElection

    def _handle_history_message(self, msg):
        for m_data in msg.data['history']:
            hist_msg = Message(m_data['type'], m_data['sender'], m_data['timestamp'], m_data['data'])
            # Deduplicate based on message id
            if 'id' in hist_msg.data and hist_msg.data['id'] in self.seen_message_ids:
                continue
            # Add to messages and display
            self.messages.append(hist_msg)
            self.messages.sort(key=lambda m: sum(m.timestamp.values()) if isinstance(m.timestamp, dict) else m.timestamp)
            if 'id' in hist_msg.data:
                self.seen_message_ids.add(hist_msg.data['id'])
            self._display_message(hist_msg)

    def _handle_chat_message(self, msg):
        # Check if already processed
        if 'id' in msg.data and msg.data['id'] in self.seen_message_ids:
            logging.debug(f"Ignoring duplicate message {msg.data['id']}")
            return
        
        # Update vector clock for causal ordering
        for k, v in msg.timestamp.items():
            int_k = int(k)
            self.vector_clock[int_k] = max(self.vector_clock.get(int_k, 0), v)
        self.messages.append(msg)
        # Sort by vector clock (simple ordering by sum of values)
        self.messages.sort(key=lambda m: sum(m.timestamp.values()))
        logging.info(f"Received chat: {msg.data['text']} from {msg.sender_id} with vector {msg.timestamp}")
        if 'id' in msg.data:
            self.seen_message_ids.add(msg.data['id'])
        self._display_message(msg)
        # If message sender unknown, try to learn about them
        if msg.sender_id not in self.nodes and msg.sender_id not in self.usernames:
            logging.warning(f"Received message from unknown node {msg.sender_id}, requesting discovery")
        
        # Forward message to all other known nodes (message relay/flooding)
        forwarded_to = []
        for nid in self.nodes:
            if nid != self.node_id and nid != msg.sender_id:
                logging.debug(f"Forwarding chat message to node {nid}")
                forwarded_to.append(nid)
                self._send_udp(nid, msg)
        if not forwarded_to and self.nodes:
            logging.info(f"Message from {msg.sender_id}: no nodes to forward to (known nodes: {list(self.nodes.keys())})")
        # Send ACK via UDP
        ack = Message(ACK, self.node_id, time.time(), {'msg_id': msg.data.get('id')})
        self._send_udp(msg.sender_id, ack)

    def _display_message(self, msg):
        if self.gui:
            self.gui.add_message(msg)

    def _display_system_message(self, text):
        if self.gui:
            self.gui.add_system_message(text)

    def _update_status(self):
        if self.gui:
            nodes_str = ", ".join(str(nid) for nid in sorted(self.nodes.keys()))
            coord_str = f"Coordinator: {self.coordinator}" if self.coordinator else "Electing..."
            self.gui.update_status(f"Nodes: {nodes_str} | {coord_str}")
            logging.debug(f"Network topology for node {self.node_id}: {sorted(self.nodes.keys())}")

    def _broadcast_node_info(self, node_id, username):
        """Tell all known nodes about a newly discovered node"""
        for known_nid in self.nodes:
            if known_nid != self.node_id and known_nid != node_id:
                msg = Message(DISCOVERY, self.node_id, time.time(), 
                            {'port': self.nodes[node_id][1], 'id': node_id, 'username': username})
                self._send_udp(known_nid, msg)
                logging.debug(f"Broadcasting discovery of node {node_id} to node {known_nid}")
            logging.debug(f"Network topology for node {self.node_id}: {sorted(self.nodes.keys())}")

    def _start_heartbeat(self):
        def heartbeat():
            while self.running:
                for nid, (ip, port) in list(self.nodes.items()):
                    if nid != self.node_id:
                        try:
                            msg = Message(HEARTBEAT, self.node_id, time.time(), {})
                            self.sock_udp.sendto(msg.to_json().encode(), (ip, port))
                        except Exception as e:
                            logging.error(f"Failed to send heartbeat to {nid}: {e}")
                time.sleep(0.5)  # Send heartbeat every 500ms for faster detection
        self.heartbeat_thread = threading.Thread(target=heartbeat, daemon=True)
        self.heartbeat_thread.start()

    def _start_failure_check(self):
        def check_failures():
            while self.running:
                current_time = time.time()
                to_remove = []
                for nid in self.nodes:
                    last_time = self.last_seen.get(nid, current_time)
                    time_since = current_time - last_time
                    if time_since > 60:  # 60 seconds timeout for better stability
                        logging.info(f"[FAULT] Node {nid} timeout: {time_since:.1f}s without heartbeat")
                        to_remove.append(nid)
                for nid in to_remove:
                    username = self.usernames.get(nid, f"Node{nid}")
                    self.disconnected[nid] = (username, current_time)
                    del self.nodes[nid]
                    if nid in self.vector_clock:
                        del self.vector_clock[nid]
                    if nid in self.usernames:
                        del self.usernames[nid]
                    logging.info(f"Detected failure of node {nid}")
                    self._display_system_message(f"Participant {username} disconnected")
                    self._update_status()
                time.sleep(3)  # Check for failures every 3 seconds
        self.failure_check_thread = threading.Thread(target=check_failures, daemon=True)
        self.failure_check_thread.start()

    def send_chat(self, text):
        self.vector_clock[self.node_id] += 1
        msg_id = f"{self.node_id}-{self.vector_clock[self.node_id]}"
        msg = Message(CHAT, self.node_id, self.vector_clock.copy(), {'text': text, 'id': msg_id})
        if 'id' in msg.data:
            self.seen_message_ids.add(msg.data['id'])
        # Send to all nodes via UDP
        node_list = sorted([nid for nid in self.nodes if nid != self.node_id])
        logging.info(f"Sent chat to nodes {node_list}: {text} with vector {self.vector_clock}")
        for nid in self.nodes:
            if nid != self.node_id:
                self._send_udp(nid, msg)
        self._display_message(msg)

    def _send_udp(self, node_id, msg):
        if node_id in self.nodes:
            ip, port = self.nodes[node_id]
            try:
                self.sock_udp.sendto(msg.to_json().encode(), (ip, port))
                logging.debug(f"Sent {msg.msg_type} to node {node_id}")
            except Exception as e:
                logging.error(f"Failed to send {msg.msg_type} to {node_id} ({ip}:{port}): {e}")