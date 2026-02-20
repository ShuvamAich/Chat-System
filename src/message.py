"""
Message types for the distributed chat system.
"""

import json
from dataclasses import dataclass
from typing import Dict, Any

@dataclass
class Message:
    msg_type: str
    sender_id: int
    timestamp: float
    data: Dict[str, Any]

    def to_json(self) -> str:
        return json.dumps({
            'type': self.msg_type,
            'sender': self.sender_id,
            'timestamp': self.timestamp,
            'data': self.data
        })

    @staticmethod
    def from_json(json_str: str) -> 'Message':
        d = json.loads(json_str)
        return Message(
            msg_type=d['type'],
            sender_id=d['sender'],
            timestamp=d['timestamp'],
            data=d['data']
        )

# Message types
DISCOVERY = 'discovery'
HEARTBEAT = 'heartbeat'
CHAT = 'chat'
ACK = 'ack'
ELECTION = 'election'
COORDINATOR = 'coordinator'
OK = 'ok'
HISTORY = 'history'