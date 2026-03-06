from __future__ import annotations

import sqlite3
from dataclasses import dataclass

from storage import queue_post


@dataclass(frozen=True)
class OutboxPublisher:
    destination: str

    def publish(self, con: sqlite3.Connection, kind: str, text: str) -> bool:
        return queue_post(con, destination=self.destination, kind=kind, text=text)

