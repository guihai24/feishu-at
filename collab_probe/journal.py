"""Minimal transactional journal to test durable result and outbox behavior."""

from dataclasses import asdict
import json
import sqlite3

from .protocol import Envelope


class JournalError(ValueError):
    pass


def encode(envelope):
    envelope.validate()
    return json.dumps(asdict(envelope), ensure_ascii=False, sort_keys=True)


class Journal:
    def __init__(self, path):
        self.db=sqlite3.connect(path)
        self.db.row_factory=sqlite3.Row
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS waiting (
                child TEXT PRIMARY KEY, parent TEXT NOT NULL,
                session TEXT NOT NULL, result TEXT);
            CREATE TABLE IF NOT EXISTS inbox (
                scope TEXT NOT NULL, message TEXT NOT NULL, event TEXT NOT NULL,
                PRIMARY KEY(scope,message), UNIQUE(scope,event));
            CREATE TABLE IF NOT EXISTS resumes (
                parent TEXT PRIMARY KEY, session TEXT NOT NULL,
                body TEXT NOT NULL, resumed INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS outbox (
                event TEXT PRIMARY KEY, payload TEXT NOT NULL,
                target TEXT NOT NULL, message TEXT);
        """)

    def __enter__(self):return self

    def __exit__(self,*_):self.db.close()

    def wait_for(self,parent_id,child_id,session_id):
        with self.db:
            old=self.db.execute("SELECT * FROM waiting WHERE child=?",(child_id,)).fetchone()
            if old:
                if (old["parent"],old["session"]) != (parent_id,session_id):
                    raise JournalError("immutable waiting binding mismatch")
                return
            self.db.execute("INSERT INTO waiting VALUES (?,?,?,NULL)",(child_id,parent_id,session_id))

    def accept_result(self,scope,message_id,envelope):
        envelope.validate()
        if envelope.kind != "result":raise JournalError("result required")
        with self.db:
            old=self.db.execute("SELECT 1 FROM inbox WHERE scope=? AND (message=? OR event=?)",
                                (scope,message_id,envelope.event_id)).fetchone()
            if old:return False
            waiting=self.db.execute("SELECT * FROM waiting WHERE child=?",(envelope.task_id,)).fetchone()
            if not waiting or waiting["parent"] != envelope.parent_task_id:
                raise JournalError("unrelated parent or missing dependency")
            if waiting["result"] is not None and waiting["result"] != envelope.body:
                raise JournalError("conflicting result for completed child")
            self.db.execute("INSERT INTO inbox VALUES (?,?,?)",(scope,message_id,envelope.event_id))
            if waiting["result"] is not None:return False
            self.db.execute("UPDATE waiting SET result=? WHERE child=?",(envelope.body,envelope.task_id))
            siblings=self.db.execute("SELECT child,result FROM waiting WHERE parent=? ORDER BY child",(waiting["parent"],)).fetchall()
            if all(row["result"] is not None for row in siblings):
                combined=envelope.body if len(siblings)==1 else json.dumps({row["child"]:row["result"] for row in siblings},ensure_ascii=False)
                self.db.execute("INSERT INTO resumes VALUES (?,?,?,0)",
                                (waiting["parent"],waiting["session"],combined))
            return True

    def pending_resumes(self):
        return [dict(row) for row in self.db.execute(
            "SELECT parent AS parent_id, session AS session_id, body FROM resumes WHERE resumed=0 ORDER BY parent")]

    def mark_resumed(self,parent_id):
        with self.db:self.db.execute("UPDATE resumes SET resumed=1 WHERE parent=?",(parent_id,))

    def queue_outgoing(self,envelope,target):
        payload=encode(envelope)
        with self.db:
            old=self.db.execute("SELECT * FROM outbox WHERE event=?",(envelope.event_id,)).fetchone()
            if old:
                if old["payload"] != payload or old["target"] != target:
                    raise JournalError("immutable outgoing event mismatch")
                return
            self.db.execute("INSERT INTO outbox VALUES (?,?,?,NULL)",(envelope.event_id,payload,target))

    def pending_outgoing(self):
        return [{"event_id":row["event"],"target":row["target"],
                 "envelope":Envelope(**json.loads(row["payload"]))}
                for row in self.db.execute("SELECT * FROM outbox WHERE message IS NULL ORDER BY event")]

    def mark_sent(self,event_id,message_id):
        with self.db:self.db.execute("UPDATE outbox SET message=? WHERE event=?",(message_id,event_id))
