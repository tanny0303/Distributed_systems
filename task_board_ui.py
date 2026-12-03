import json
import queue
import socket
import threading
import tkinter as tk
from tkinter import messagebox, ttk


STATUSES = ("To Do", "In Progress", "Done")


class TaskBoardApp:
    def __init__(self, root, send_request):
        self.root = root
        self.send_request = send_request
        self.root.title("Task Board")
        self.root.geometry("900x520")
        self.root.minsize(720, 420)

        self.tasks = []
        self.selected_task_id = None
        self.response_queue = queue.Queue()
        self.request_in_progress = False
        self.task_views = {}
        self.busy_widgets = []

        self._build_ui()
        self.root.after(100, self.refresh_tasks)

    def _build_ui(self):
        self.root.columnconfigure(0, weight=1)
        self.root.rowconfigure(0, weight=1)

        content = ttk.Frame(self.root, padding=16)
        content.grid(row=0, column=0, sticky="nsew")
        content.columnconfigure(0, weight=1)
        content.rowconfigure(2, weight=1)

        heading = ttk.Label(
            content,
            text="Task Board",
            font=("TkDefaultFont", 18, "bold"),
        )
        heading.grid(row=0, column=0, sticky="w", pady=(0, 12))

        add_frame = ttk.Frame(content)
        add_frame.grid(row=1, column=0, sticky="ew", pady=(0, 12))
        add_frame.columnconfigure(0, weight=1)
        self.title_entry = ttk.Entry(add_frame)
        self.title_entry.grid(row=0, column=0, sticky="ew", padx=(0, 8))
        self.title_entry.bind("<Return>", lambda _event: self.add_task())
        self.add_button = ttk.Button(add_frame, text="Add task", command=self.add_task)
        self.add_button.grid(row=0, column=1)

        board = ttk.Frame(content)
        board.grid(row=2, column=0, sticky="nsew")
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
        self.status_choice = tk.StringVar(value=STATUSES[0])
        self.status_picker = ttk.Combobox(
            controls,
            textvariable=self.status_choice,
            values=STATUSES,
            state="readonly",
            width=16,
        )
        self.status_picker.grid(row=0, column=0, padx=(0, 8))
        self.move_button = ttk.Button(
            controls,
            text="Move selected",
            command=self.move_selected_task,
        )
        self.move_button.grid(row=0, column=1, padx=(0, 8))
        self.delete_button = ttk.Button(
            controls,
            text="Delete selected",
            command=self.delete_selected_task,
        )
        self.delete_button.grid(row=0, column=2, padx=(0, 8))
        self.refresh_button = ttk.Button(
            controls,
            text="Refresh",
            command=self.refresh_tasks,
        )
        self.refresh_button.grid(row=0, column=3)

        self.message = tk.StringVar(value="Connecting to task board...")
        ttk.Label(content, textvariable=self.message).grid(
            row=4,
            column=0,
            sticky="w",
            pady=(10, 0),
        )
        self.busy_widgets = [
            self.title_entry,
            self.add_button,
            self.status_picker,
            self.move_button,
            self.delete_button,
            self.refresh_button,
        ]

    def _on_task_selected(self, event):
        selected = event.widget.selection()
        if selected:
            for task_view in self.task_views.values():
                other_selection = task_view.selection()
                if task_view is not event.widget and other_selection:
                    task_view.selection_remove(*other_selection)

        self.selected_task_id = None
        for task_view in self.task_views.values():
            selection = task_view.selection()
            if selection:
                self.selected_task_id = int(selection[0])
                break

    def _render_tasks(self):
        self.selected_task_id = None
        for status, task_view in self.task_views.items():
            task_view.delete(*task_view.get_children())
            for task in self.tasks:
                if task["status"] == status:
                    task_view.insert(
                        "",
                        "end",
                        iid=str(task["id"]),
                        text="[{}] {}".format(task["id"], task["title"]),
                    )

    def _selected_task(self):
        for task in self.tasks:
            if task["id"] == self.selected_task_id:
                return task
        return None

    def add_task(self):
        title = self.title_entry.get().strip()
        if not title:
            self.message.set("Enter a task title first.")
            return
        self._send_action({"action": "add", "title": title})

    def move_selected_task(self):
        task = self._selected_task()
        if task is None:
            self.message.set("Select a task to change its status.")
            return
        self._send_action({
            "action": "update",
            "id": task["id"],
            "status": self.status_choice.get(),
        })

    def delete_selected_task(self):
        task = self._selected_task()
        if task is None:
            self.message.set("Select a task to delete.")
            return
        confirmed = messagebox.askyesno(
            "Delete task",
            'Delete "{}"?'.format(task["title"]),
            parent=self.root,
        )
        if confirmed:
            self._send_action({"action": "delete", "id": task["id"]})

    def refresh_tasks(self):
        self._send_action({"action": "list"})

    def _send_action(self, request):
        if self.request_in_progress:
            return
        self.request_in_progress = True
        self.message.set("Contacting task board...")
        for widget in self.busy_widgets:
            widget.configure(state="disabled")

        worker = threading.Thread(
            target=self._request_worker,
            args=(request,),
            daemon=True,
        )
        worker.start()
        self.root.after(50, self._check_response)

    def _request_worker(self, request):
        try:
            result = self.send_request(request)
            self.response_queue.put((request, result, None))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            self.response_queue.put((request, None, error))

    def _check_response(self):
        try:
            request, response, error = self.response_queue.get_nowait()
        except queue.Empty:
            self.root.after(50, self._check_response)
            return

        self.request_in_progress = False
        for widget in self.busy_widgets:
            widget.configure(state="readonly" if widget is self.status_picker else "normal")

        if error is not None:
            if isinstance(error, socket.timeout):
                self.message.set("No server response. Check that it is running and reachable.")
            else:
                self.message.set("Could not communicate with the server: {}".format(error))
            return

        if not isinstance(response, dict) or not isinstance(response.get("ok"), bool):
            self.message.set("The server returned an invalid response.")
            return

        self.message.set(response.get("message", ""))
        if not response["ok"]:
            return

        tasks = response.get("tasks")
        if not isinstance(tasks, list):
            self.message.set("The server response did not include a task list.")
            return

        self.tasks = tasks
        self._render_tasks()
        if request["action"] == "add":
            self.title_entry.delete(0, tk.END)


def launch(send_request):
    root = tk.Tk()
    TaskBoardApp(root, send_request)
    root.mainloop()
