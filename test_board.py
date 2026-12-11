import unittest

from board import STATUSES, Board


class BoardTests(unittest.TestCase):
    def setUp(self):
        self.board = Board()

    def test_add_edit_move_delete(self):
        self.assertEqual(self.board.apply({"action": "add", "title": "Write tests"}), (True, "Card 1 added."))
        self.assertEqual(self.board.card_list(), [{"id": 1, "title": "Write tests", "status": "To Do"}])
        self.assertTrue(self.board.apply({"action": "edit", "id": 1, "title": "Write more tests"})[0])
        self.assertTrue(self.board.apply({"action": "move", "id": 1, "status": STATUSES[1]})[0])
        self.assertEqual(self.board.cards[1], {"id": 1, "title": "Write more tests", "status": "In Progress"})
        self.assertTrue(self.board.apply({"action": "delete", "id": 1})[0])
        self.assertEqual(self.board.card_list(), [])

    def test_rejects_invalid_operations(self):
        self.assertFalse(self.board.apply({"action": "add", "title": "  "})[0])
        self.assertFalse(self.board.apply({"action": "move", "id": 1, "status": "Done"})[0])
        self.board.apply({"action": "add", "title": "Task"})
        self.assertFalse(self.board.apply({"action": "move", "id": 1, "status": "Blocked"})[0])
        self.assertFalse(self.board.apply({"action": "delete", "id": True})[0])
        self.assertFalse(self.board.apply({"action": "explode"})[0])

    def test_same_order_gives_same_board_everywhere(self):
        ops = [{"action": "add", "title": "a"}, {"action": "add", "title": "b"},
               {"action": "move", "id": 1, "status": "Done"}, {"action": "delete", "id": 1},
               {"action": "move", "id": 1, "status": "In Progress"}]   # last one fails: card deleted
        replica1, replica2 = Board(), Board()
        for op in ops:
            self.assertEqual(replica1.apply(op), replica2.apply(op))
        self.assertEqual(replica1.digest(), replica2.digest())

    def test_snapshot_round_trip(self):
        self.board.apply({"action": "add", "title": "x"})
        self.board.apply({"action": "add", "title": "y"})
        self.board.apply({"action": "delete", "id": 1})
        copy = Board.from_dict(self.board.to_dict())
        self.assertEqual(copy.digest(), self.board.digest())
        self.assertEqual(copy.apply({"action": "add", "title": "z"}), (True, "Card 3 added."))


if __name__ == "__main__":
    unittest.main()
