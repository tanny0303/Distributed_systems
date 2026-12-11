"""Tkinter GUI for SyncBoard (adapted from the original Task Board UI).

The GUI thread never touches the network: the ClientNode's network thread puts
notifications on a queue, which the GUI polls every 100 ms and re-renders from.
"""
import queue
import tkinter as tk
from tkinter import messagebox, simpledialog, ttk

from board import STATUSES


class TaskBoardApp:
    def __init__(self, root, node):
        self.root = root
        self.node = node
        self.root.title("SyncBoard - client {}".format(node.client_id[:8]))
        self.root.geometry("960x560")
        self.root.minsize(720, 420)
        self.selected_task_id = None
        self.task_views = {}
        self._build_ui()
        self.root.after(100, self._poll)

    def _build_ui(self):
        self.root.columnconfigure(0, weight=1)
        self.root.rowconfigure(0, weight=1)

        content = ttk.Frame(self.root, padding=16)
        content.grid(row=0, column=0, sticky="nsew")
        content.columnconfigure(0, weight=1)
        content.rowconfigure(2, weight=1)

        ttk.Label(content, text="SyncBoard", font=("TkDefaultFont", 18, "bold")).grid(
            row=0, column=0, sticky="w", pady=(0, 12))

        add_frame = ttk.Frame(content)
        add_frame.grid(row=1, column=0, sticky="ew", pady=(0, 12))
        add_frame.columnconfigure(0, weight=1)
        self.title_entry = ttk.Entry(add_frame)
        self.title_entry.grid(row=0, column=0, sticky="ew", padx=(0, 8))
        self.title_entry.bind("<Return>", lambda _event: self.add_task())
        ttk.Button(add_frame, text="Add card", command=self.add_task).grid(row=0, column=1)

        board = ttk.Frame(content)
        board.grid(row=2, column=0, sticky="nsew")
        board.rowconfigure(0, weight=1)
        for column, status in enumerate(STATUSES):
            board.columnconfigure(column, weight=1, uniform="status")
            panel = ttk.LabelFrame(board, text=status, padding=8)
            panel.grid(row=0, column=column, sticky="nsew", padx=5)
            panel.columnconfigure(0, weight=1)
            panel.rowconfigure(0, weight=1)
            task_view = ttk.Treeview(panel, show="tree", selectmode="browse", height=14)
            task_view.grid(row=0, column=0, sticky="nsew")
            task_view.bind("<<TreeviewSelect>>", self._on_task_selected)
            self.task_views[status] = task_view

        controls = ttk.Frame(content)
        controls.grid(row=3, column=0, sticky="ew", pady=(12, 0))
        self.status_choice = tk.StringVar(value=STATUSES[1])
        ttk.Combobox(controls, textvariable=self.status_choice, values=STATUSES,
                     state="readonly", width=16).grid(row=0, column=0, padx=(0, 8))
        ttk.Button(controls, text="Move selected", command=self.move_selected_task).grid(row=0, column=1, padx=(0, 8))
        ttk.Button(controls, text="Edit selected", command=self.edit_selected_task).grid(row=0, column=2, padx=(0, 8))
        ttk.Button(controls, text="Delete selected", command=self.delete_selected_task).grid(row=0, column=3)

        self.message = tk.StringVar(value="")
        ttk.Label(content, textvariable=self.message).grid(row=4, column=0, sticky="w", pady=(10, 0))
        self.status = tk.StringVar(value="Looking for the leader...")
        ttk.Label(content, textvariable=self.status, foreground="#555").grid(row=5, column=0, sticky="w")

    # ------------------------------------------------------------ rendering
    def _poll(self):
        render = False
        try:
            while True:
                kind, payload = self.node.ui_queue.get_nowait()
                if kind == "board":
                    render = True
                elif kind == "result":
                    ok, text = payload
                    self.message.set(text if ok else "Rejected: " + text)
                elif kind == "event":
                    self.message.set("Update " + payload)
        except queue.Empty:
            pass
        if render:
            self._render_tasks()
        self.status.set(self.node.status_text())
        self.root.after(100, self._poll)

    def _render_tasks(self):
        keep = self.selected_task_id
        for status, task_view in self.task_views.items():
            task_view.delete(*task_view.get_children())
        for task in self.node.cards():
            view = self.task_views.get(task["status"])
            if view is not None:
                view.insert("", "end", iid=str(task["id"]), text="[{}] {}".format(task["id"], task["title"]))
        self.selected_task_id = None
        if keep is not None:
            for task_view in self.task_views.values():
                if task_view.exists(str(keep)):
                    task_view.selection_set(str(keep))
                    self.selected_task_id = keep

    def _on_task_selected(self, event):
        selected = event.widget.selection()
        if selected:
            for task_view in self.task_views.values():
                if task_view is not event.widget and task_view.selection():
                    task_view.selection_remove(*task_view.selection())
            self.selected_task_id = int(selected[0])

    def _selected_task(self):
        for task in self.node.cards():
            if task["id"] == self.selected_task_id:
                return task
        return None

    # ------------------------------------------------------------ actions
    def add_task(self):
        title = self.title_entry.get().strip()
        if not title:
            self.message.set("Enter a card title first.")
            return
        self.node.submit({"action": "add", "title": title})
        self.title_entry.delete(0, tk.END)

    def move_selected_task(self):
        task = self._selected_task()
        if task is None:
            self.message.set("Select a card to move.")
            return
        self.node.submit({"action": "move", "id": task["id"], "status": self.status_choice.get()})

    def edit_selected_task(self):
        task = self._selected_task()
        if task is None:
            self.message.set("Select a card to edit.")
            return
        title = simpledialog.askstring("Edit card", "New title:", initialvalue=task["title"], parent=self.root)
        if title and title.strip():
            self.node.submit({"action": "edit", "id": task["id"], "title": title.strip()})

    def delete_selected_task(self):
        task = self._selected_task()
        if task is None:
            self.message.set("Select a card to delete.")
            return
        if messagebox.askyesno("Delete card", 'Delete "{}"?'.format(task["title"]), parent=self.root):
            self.node.submit({"action": "delete", "id": task["id"]})


def launch(node):
    root = tk.Tk()
    TaskBoardApp(root, node)
    root.mainloop()
    node.stop()
