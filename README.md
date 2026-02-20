# Distributed Chat System

A state-of-the-art distributed chat system implementing dynamic node discovery, leader election, fault tolerance, and reliable communication.

## Features

- Dynamic discovery of nodes using multicast
- Hybrid architecture (peer-to-peer with leader election)
- UDP communication (unreliable, for demo)
- Concurrency with threading
- Leader election using Bully algorithm
- Group view communication
- Fault tolerance with heartbeats
- Causal ordering using vector clocks
- Reliability with acknowledgments (via UDP)
- Detailed logging with timestamps for demonstration

## Installation

1. Clone the repository
2. Install dependencies: `pip install -r requirements.txt`
3. Run the system: `python main.py`

## Usage

To run the system, start multiple nodes in different terminals.

For each node, run:

```
python main.py --id <unique_id> --port <port> --password <chatroom_password>
```

A GUI window will open for each node, showing the chat interface, status, and logs.

Nodes will discover each other via multicast (only if passwords match), elect a leader, and allow chatting.

Messages are ordered using Lamport timestamps, logged with timestamps.

Fault tolerance: Nodes send heartbeats; failures detected after 30 seconds of no heartbeat, logged and removed from group.

For demo, observe the GUIs and logs for discovery, election, ordering, and fault events.