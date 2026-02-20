"""
GUI for the distributed chat system using Tkinter.
"""

import tkinter as tk
import threading
import logging
from .node import Node

class ChatGUI:
    def __init__(self, node_id: int, port: int, mode: str, password: str):
        logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
        
        # Ask for username
        import tkinter.simpledialog as sd
        root_temp = tk.Tk()
        root_temp.withdraw()
        username = sd.askstring("Username", "Enter your username:", parent=root_temp)
        if not username:
            username = f"Node{node_id}"
        root_temp.destroy()
        
        self.node = Node(node_id, port, mode, password, username)
        self.node.gui = self  # Reference back
        
        # Colors for users
        self.user_colors = {}
        self.color_list = ["blue", "green", "red", "purple", "orange", "brown", "pink", "gray"]
        self.color_index = 0
        self.root = tk.Tk()
        self.root.title(f"Distributed Chat - {username} (Node {node_id})")
        
        # Chat history
        self.chat_frame = tk.Frame(self.root)
        self.chat_frame.pack(pady=10)
        self.chat_area = tk.Text(self.chat_frame, height=20, width=50, state='disabled', bg="white", fg="black", font=("Roboto", 10))
        self.chat_scroll = tk.Scrollbar(self.chat_frame, command=self.chat_area.yview)
        self.chat_area.config(yscrollcommand=self.chat_scroll.set)
        self.chat_area.pack(side=tk.LEFT)
        self.chat_scroll.pack(side=tk.RIGHT, fill=tk.Y)
        
        # Configure tags
        self.chat_area.tag_configure("system", foreground="red", font=("Roboto", 9, "italic"))
        
        # Input
        self.input_frame = tk.Frame(self.root, bg="#f0f0f0")
        self.input_frame.pack(pady=5)
        self.entry = tk.Entry(self.input_frame, width=40, font=("Roboto", 10))
        self.entry.pack(side=tk.LEFT, fill=tk.X, expand=True)
        self.send_button = tk.Button(self.input_frame, text="Send", command=self.send_message, bg="#4CAF50", fg="white", font=("Roboto", 10, "bold"))
        self.send_button.pack(side=tk.RIGHT, padx=(5,0))
        
        # Status
        self.status_label = tk.Label(self.root, text="Initializing...", bg="#f0f0f0", fg="black", font=("Roboto", 9))
        self.status_label.pack(pady=5)
        
        # Logs
        self.log_frame = tk.Frame(self.root, bg="#f0f0f0")
        self.log_frame.pack(pady=5, fill=tk.X)
        self.log_area = tk.Text(self.log_frame, height=5, width=50, state='disabled', bg="#e8e8e8", fg="black", font=("Courier", 8))
        self.log_scroll = tk.Scrollbar(self.log_frame, command=self.log_area.yview)
        self.log_area.config(yscrollcommand=self.log_scroll.set)
        self.log_area.pack(side=tk.LEFT, fill=tk.X, expand=True)
        self.log_scroll.pack(side=tk.RIGHT, fill=tk.Y)
        
        # Bind enter key
        self.entry.bind("<Return>", lambda e: self.send_message())
        
        # Start node in thread
        self.node_thread = threading.Thread(target=self.node.start, daemon=True)
        self.node_thread.start()

    def send_message(self):
        text = self.entry.get().strip()
        if text:
            self.node.send_chat(text)
            self.entry.delete(0, tk.END)

    def add_message(self, msg):
        username = self.node.usernames.get(msg.sender_id, f"Node{msg.sender_id}")
        if username not in self.user_colors:
            self.user_colors[username] = self.color_list[self.color_index % len(self.color_list)]
            self.color_index += 1
            self.chat_area.tag_configure(username, foreground=self.user_colors[username])
        self.chat_area.config(state='normal')
        self.chat_area.insert(tk.END, f"[{msg.timestamp}] {username}: {msg.data['text']}\n", username)
        self.chat_area.see(tk.END)
        self.chat_area.config(state='disabled')

    def add_system_message(self, text):
        self.chat_area.config(state='normal')
        self.chat_area.insert(tk.END, f"[SYSTEM] {text}\n", "system")
        self.chat_area.see(tk.END)
        self.chat_area.config(state='disabled')

    def add_log(self, log_msg):
        self.log_area.config(state='normal')
        self.log_area.insert(tk.END, log_msg + "\n")
        self.log_area.see(tk.END)
        self.log_area.config(state='disabled')

    def update_status(self, status):
        self.status_label.config(text=status)

    def run(self):
        self.root.mainloop()