"""Local four-round leases, separate from resident protocol lifetime."""
from collections import deque
from dataclasses import dataclass
from threading import Condition
from uuid import uuid4


@dataclass(frozen=True)
class RunPermit:
    task: str
    attempt: str
    generation: int
    token: str


class RunPermitBroker:
    def __init__(self, capacity: int = 4):
        if type(capacity) is not int or capacity != 4:
            raise ValueError('runtime supports exactly four active model rounds')
        self.capacity = capacity
        self._cond = Condition()
        self._leases = {}
        self._tickets = deque()
        self._ticket_users = {}
        self._closed = False

    def _key(self, task, attempt, generation):
        if not task or not attempt or type(generation) is not int or generation < 0:
            raise ValueError('actual task attempt and generation required')
        return task, attempt, generation

    def _acquire(self, key):
        permit = RunPermit(*key, uuid4().hex)
        self._leases[key] = permit
        return permit

    def try_acquire(self, task: str, attempt: str, generation: int):
        key = self._key(task, attempt, generation)
        with self._cond:
            if self._closed:
                return None
            if key in self._leases:
                return self._leases[key]
            if self._tickets or len(self._leases) >= self.capacity:
                return None
            return self._acquire(key)

    def reacquire(self, task: str, attempt: str, generation: int, *, cancel_event):
        key = self._key(task, attempt, generation)
        with self._cond:
            if self._closed or cancel_event.is_set():
                return None
            if key in self._leases:
                return self._leases[key]
            if key not in self._ticket_users:
                self._tickets.append(key)
                self._ticket_users[key] = 0
            self._ticket_users[key] += 1
            try:
                while not self._closed and not cancel_event.is_set():
                    if key in self._leases:
                        return self._leases[key]
                    if self._tickets[0] == key and len(self._leases) < self.capacity:
                        self._tickets.popleft()
                        permit = self._acquire(key)
                        self._cond.notify_all()
                        return permit
                    self._cond.wait(.05)  # threading.Event has no Condition callback
                return None
            finally:
                users = self._ticket_users[key] - 1
                if users:
                    self._ticket_users[key] = users
                else:
                    self._ticket_users.pop(key)
                    if key in self._tickets:
                        self._tickets.remove(key)
                    self._cond.notify_all()

    def release(self, permit: RunPermit) -> bool:
        if not isinstance(permit, RunPermit):
            return False
        key = permit.task, permit.attempt, permit.generation
        with self._cond:
            if self._leases.get(key) != permit:
                return False
            del self._leases[key]
            self._cond.notify_all()
            return True

    def snapshot(self):
        with self._cond:
            return {'active': len(self._leases), 'active_tasks': [p.task for p in self._leases.values()],
                    'resume_waiters': len(self._tickets), 'capacity': self.capacity}

    def close(self):
        with self._cond:
            self._closed = True
            self._cond.notify_all()
