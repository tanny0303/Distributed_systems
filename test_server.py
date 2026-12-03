import unittest

from server import STATUSES, TaskBoard, process_request


class TaskBoardTests(unittest.TestCase):
    def setUp(self):
        self.board = TaskBoard()

    def test_new_task_starts_as_to_do_and_can_be_updated_and_deleted(self):
        added = self.board.handle_request({"action": "add", "title": "Write tests"})
        self.assertTrue(added["ok"])
        self.assertEqual(added["tasks"], [
            {"id": 1, "title": "Write tests", "status": "To Do"},
        ])

        updated = self.board.handle_request({
            "action": "update",
            "id": 1,
            "status": "In Progress",
        })
        self.assertTrue(updated["ok"])
        self.assertEqual(updated["tasks"][0]["status"], "In Progress")

        deleted = self.board.handle_request({"action": "delete", "id": 1})
        self.assertTrue(deleted["ok"])
        self.assertEqual(deleted["tasks"], [])

    def test_rejects_empty_titles_unknown_tasks_and_invalid_statuses(self):
        self.assertFalse(
            self.board.handle_request({"action": "add", "title": "  "})["ok"]
        )
        self.assertFalse(
            self.board.handle_request({
                "action": "update",
                "id": 1,
                "status": STATUSES[1],
            })["ok"]
        )

        self.board.handle_request({"action": "add", "title": "Task"})
        self.assertFalse(
            self.board.handle_request({
                "action": "update",
                "id": 1,
                "status": "Blocked",
            })["ok"]
        )

    def test_malformed_json_is_reported_without_changing_tasks(self):
        response = process_request(b"{bad json", self.board)
        self.assertFalse(response["ok"])
        self.assertEqual(self.board.tasks, [])


if __name__ == "__main__":
    unittest.main()
