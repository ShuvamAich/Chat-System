#!/usr/bin/env python3
"""
Main entry point for the Distributed Chat System.
"""

import argparse
from src.gui import ChatGUI

def main():
    parser = argparse.ArgumentParser(description='Distributed Chat System')
    parser.add_argument('--id', type=int, required=True, help='Node ID')
    parser.add_argument('--port', type=int, default=5000, help='Port to listen on')
    parser.add_argument('--mode', choices=['server', 'client'], default='client', help='Mode: server or client')
    parser.add_argument('--password', type=str, required=True, help='Chatroom password')

    args = parser.parse_args()

    gui = ChatGUI(args.id, args.port, args.mode, args.password)
    gui.run()

if __name__ == '__main__':
    main()