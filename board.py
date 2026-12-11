"""The Kanban board state machine (adapted from the original TaskBoard).

Every server replica and every client holds a Board. Operations are applied in
the global sequence order chosen by the leader, and ``apply`` is deterministic,
so every copy of the board ends up identical (same card IDs, same columns).
"""
import hashlib
import json

STATUSES = ("To Do", "In Progress", "Done")
MAX_TITLE = 200


def _valid_title(title):
    return isinstance(title, str) and title.strip() and len(title.strip()) <= MAX_TITLE


class Board:
    def __init__(self):
        self.cards = {}
        self.next_id = 1

    # ------------------------------------------------------------ validation
    def check(self, op):
        """Return (ok, message) without changing anything."""
        if not isinstance(op, dict):
            return False, "Operation must be a JSON object."
        action = op.get("action")
        if action == "add":
            if not _valid_title(op.get("title")):
                return False, "Card title must be 1-{} characters.".format(MAX_TITLE)
            if op.get("status", STATUSES[0]) not in STATUSES:
                return False, "Status is not valid."
            return True, ""
        if action in ("edit", "move", "delete"):
            card_id = op.get("id")
            if isinstance(card_id, bool) or not isinstance(card_id, int) or card_id not in self.cards:
                return False, "Card {} does not exist (maybe someone deleted it).".format(card_id)
            if action == "edit" and not _valid_title(op.get("title")):
                return False, "Card title must be 1-{} characters.".format(MAX_TITLE)
            if action == "move" and op.get("status") not in STATUSES:
                return False, "Status is not valid."
            return True, ""
        return False, "Unknown action."

    # ------------------------------------------------------------ apply
    def apply(self, op):
        ok, message = self.check(op)
        if not ok:
            return False, message
        action = op["action"]
        if action == "add":
            card_id = self.next_id
            self.next_id += 1
            self.cards[card_id] = {
                "id": card_id,
                "title": op["title"].strip(),
                "status": op.get("status", STATUSES[0]),
            }
            return True, "Card {} added.".format(card_id)
        card = self.cards[op["id"]]
        if action == "edit":
            card["title"] = op["title"].strip()
            return True, "Card {} renamed.".format(card["id"])
        if action == "move":
            card["status"] = op["status"]
            return True, "Card {} moved to {}.".format(card["id"], op["status"])
        del self.cards[card["id"]]
        return True, "Card {} deleted.".format(card["id"])

    # ------------------------------------------------------------ snapshots
    def card_list(self):
        return [dict(self.cards[key]) for key in sorted(self.cards)]

    def to_dict(self):
        return {"next_id": self.next_id, "cards": self.card_list()}

    @classmethod
    def from_dict(cls, data):
        board = cls()
        board.next_id = int(data.get("next_id", 1))
        for card in data.get("cards", []):
            board.cards[int(card["id"])] = {
                "id": int(card["id"]),
                "title": card["title"],
                "status": card["status"],
            }
        return board

    def digest(self):
        """Short fingerprint: identical on every replica that delivered the same updates."""
        raw = json.dumps(self.to_dict(), sort_keys=True).encode("utf-8")
        return hashlib.sha1(raw).hexdigest()[:8]


def describe(op):
    """Human readable one-liner for logs."""
    if not isinstance(op, dict):
        return repr(op)
    action = op.get("action")
    if action == "add":
        return "ADD '{}'".format(op.get("title"))
    if action == "edit":
        return "EDIT #{} -> '{}'".format(op.get("id"), op.get("title"))
    if action == "move":
        return "MOVE #{} -> {}".format(op.get("id"), op.get("status"))
    if action == "delete":
        return "DELETE #{}".format(op.get("id"))
    return str(op)
