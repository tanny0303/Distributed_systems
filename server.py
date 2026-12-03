import json
import socket


SERVER_ADDRESS = "192.168.0.107"
SERVER_PORT = 10001
BUFFER_SIZE = 65507
STATUSES = ("To Do", "In Progress", "Done")


class TaskBoard:
    def __init__(self):
        self.tasks = []
        self.next_task_id = 1

    def _response(self, message, ok=True):
        response = {"ok": ok, "message": message}
        if ok:
            response["tasks"] = [dict(task) for task in self.tasks]
        return response

    def _find_task(self, task_id):
        if isinstance(task_id, bool) or not isinstance(task_id, int):
            return None
        return next((task for task in self.tasks if task["id"] == task_id), None)

    def handle_request(self, request):
        if not isinstance(request, dict):
            return self._response("Request must be a JSON object.", ok=False)

        action = request.get("action")
        if action == "list":
            return self._response("Current tasks.")

        if action == "add":
            title = request.get("title")
            if not isinstance(title, str) or not title.strip():
                return self._response("Task title cannot be empty.", ok=False)

            task = {
                "id": self.next_task_id,
                "title": title.strip(),
                "status": STATUSES[0],
            }
            self.next_task_id += 1
            self.tasks.append(task)
            return self._response("Task added.")

        if action == "update":
            task = self._find_task(request.get("id"))
            if task is None:
                return self._response("Task ID was not found.", ok=False)
            status = request.get("status")
            if status not in STATUSES:
                return self._response("Status is not valid.", ok=False)
            task["status"] = status
            return self._response("Task status updated.")

        if action == "delete":
            task = self._find_task(request.get("id"))
            if task is None:
                return self._response("Task ID was not found.", ok=False)
            self.tasks.remove(task)
            return self._response("Task deleted.")

        return self._response("Unknown action.", ok=False)


def process_request(data, task_board):
    try:
        request = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {"ok": False, "message": "Request must contain valid UTF-8 JSON."}
    return task_board.handle_request(request)


def main():
    task_board = TaskBoard()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as server_socket:
        server_socket.bind((SERVER_ADDRESS, SERVER_PORT))
        print("Task board server listening at {}:{}".format(SERVER_ADDRESS, SERVER_PORT))

        while True:
            data, client_address = server_socket.recvfrom(BUFFER_SIZE)
            response = process_request(data, task_board)
            server_socket.sendto(
                json.dumps(response).encode("utf-8"),
                client_address,
            )
            print("Handled request from {}:{}".format(*client_address))


if __name__ == "__main__":
    main()
