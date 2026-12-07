"""Immutable, fsynced root controls bridge independent local/shared commits."""
from contextlib import contextmanager
from dataclasses import asdict
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
from threading import RLock, local
from uuid import uuid4

from .task_control import CancelFence, CancelNotCommitted


_LOCKS = {}
_REGISTRY_LOCK = RLock()
_HELD = local()


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False)


def root_hash(root, chat):
    return sha256(_json([root, chat]).encode()).hexdigest()


def _fsync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _private_directory(path, *, durable=False):
    try:
        path.mkdir(mode=0o700)
    except FileExistsError:
        pass
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise OSError('control directory is not private')
    if durable:
        # Retry this even when mkdir previously succeeded but parent fsync failed.
        _fsync_directory(path.parent)


def _regular(fd):
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600:
        raise OSError('control file is not private regular single-link')


class RootControlJournal:
    @classmethod
    def for_shared_path(cls, path):
        journal = cls.__new__(cls)
        journal.runtime = None
        base = Path(path).parent
        _private_directory(base)
        journal.directory = base / 'root_gates'
        _private_directory(journal.directory, durable=True)
        return journal

    def __init__(self, runtime):
        self.runtime = runtime
        shared = runtime.shared_ledger
        base = Path(shared.path).parent if shared is not None else runtime.state
        _private_directory(base)
        self.directory = base / 'root_gates'
        _private_directory(self.directory, durable=True)

    @contextmanager
    def gate(self, *, shared_root_id, chat_id):
        key = str(self.directory / (root_hash(shared_root_id, chat_id) + '.lock'))
        held=getattr(_HELD,'keys',{})
        if held and key not in held and any(
                v[2][0] != shared_root_id or Path(k).parent != self.directory for k, v in held.items()):
            raise OSError('cannot acquire another root while holding a root gate')
        with _REGISTRY_LOCK:
            lock = _LOCKS.setdefault(key, RLock())
        with lock:
            held = getattr(_HELD, 'keys', {})
            if key in held:
                held[key][0] += 1
                try:
                    yield
                finally:
                    held[key][0] -= 1
                return
            fd = os.open(key, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
            try:
                _regular(fd)
                fcntl.flock(fd, fcntl.LOCK_EX)
                held[key] = [1, fd, (shared_root_id,chat_id)]
                _HELD.keys = held
                try:
                    yield
                finally:
                    del held[key]
                    fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def held(self, *, shared_root_id, chat_id):
        key = str(self.directory / (root_hash(shared_root_id, chat_id) + '.lock'))
        return key in getattr(_HELD, 'keys', {})

    def active_scope(self):
        """Only the original root on this thread may be swept under a gate."""
        held=getattr(_HELD,'keys',{})
        if not held:return None
        if any(Path(k).parent!=self.directory for k in held):
            raise OSError('cannot sweep another shared store under a root gate')
        if len({v[2][0] for v in held.values()})!=1:
            raise OSError('multiple root gates are not supported')
        return list(held.values())[-1][2]

    def _controls(self, root, chat):
        path = self.directory / (root_hash(root, chat) + '.controls')
        _private_directory(path, durable=True)
        return path

    @staticmethod
    def verify_prepared(directory, fence, *, local_committed=False):
        """A typed fence alone grants no authority to an independent caller."""
        key = str(directory / (root_hash(fence.shared_root_id, fence.chat_id) + '.lock'))
        if key not in getattr(_HELD, 'keys', {}):
            raise OSError('prepared fence requires held original root gate')
        controls = directory / (root_hash(fence.shared_root_id, fence.chat_id) + '.controls')
        _private_directory(directory, durable=True)
        _private_directory(controls, durable=True)
        event = sha256(fence.event_key.encode()).hexdigest()
        path = controls / (event + '.intent.json')
        if _json(RootControlJournal._read(path)) != _json(asdict(fence)):
            raise OSError('prepared immutable intent differs')
        if local_committed:
            note = RootControlJournal._read(controls / (event + '.local-committed.json'))
            digest = note.get('cancellation_digest')
            if (note.get('event_key') != fence.event_key
                    or note.get('intent_digest') != sha256(_json(asdict(fence)).encode()).hexdigest()
                    or not isinstance(digest, str) or len(digest) != 64
                    or any(c not in '0123456789abcdef' for c in digest)):
                raise OSError('local cancellation commit unverified')
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            _regular(fd)
            os.fsync(fd)
        finally:
            os.close(fd)
        _fsync_directory(controls)

    @staticmethod
    def _read(path):
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            _regular(fd)
            with os.fdopen(fd, 'r', encoding='utf8', closefd=False) as stream:
                return json.load(stream)
        finally:
            os.close(fd)

    def _atomic(self, directory, name, record):
        path = directory / name
        if path.exists() or path.is_symlink():
            if self._read(path) != record:
                raise OSError('immutable control record conflicts')
            # A previous rename may have preceded a failed directory fsync.
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
            try:
                _regular(fd)
                os.fsync(fd)
            finally:
                os.close(fd)
        else:
            temp = directory / ('.tmp-' + uuid4().hex)
            fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            try:
                _regular(fd)
                with os.fdopen(fd, 'w', encoding='utf8', closefd=False) as stream:
                    stream.write(_json(record))
                    stream.flush()
                    os.fsync(fd)
                os.replace(temp, path)
            finally:
                os.close(fd)
                if temp.exists():
                    temp.unlink()
        directory_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
        return True

    def prepare_fence(self, source, link, subject_shared_task_ids, source_local_subject_task_ids, *, now):
        if not self.held(shared_root_id=link.shared_root_id, chat_id=link.chat_id):
            raise CancelNotCommitted('root gate must precede prepare')
        if (source.app_id, source.chat_id, source.root_id, source.selected_task_id) != (
                link.app_id, link.chat_id, link.local_root_id, link.local_task_id):
            raise CancelNotCommitted('source/link conflict')
        fence = CancelFence(source.event_key, source.app_id, source.root_id, source.selected_task_id,
            source.actor, source.source_message_id, self.runtime.ledger.authenticated_source_digest(source),
            link.chat_id, link.shared_root_id,
            link.shared_task_id if source.selected_task_id != source.root_id else None,
            tuple(sorted(subject_shared_task_ids)), tuple(sorted(source_local_subject_task_ids)), float(now))
        try:
            directory = self._controls(link.shared_root_id, link.chat_id)
            name = sha256(source.event_key.encode()).hexdigest() + '.intent.json'
            if (directory / name).exists():
                previous = self._read(directory / name)
                candidate = asdict(fence)
                candidate['created_at'] = previous.get('created_at')
                if _json(candidate) != _json(previous):
                    raise OSError('immutable cancel scope conflicts')
                fence = self._decode(previous, link.shared_root_id, link.chat_id)
            self._atomic(directory, name, json.loads(_json(asdict(fence))))
            return fence
        except (OSError, ValueError, TypeError) as exc:
            raise CancelNotCommitted('control fence durability unverified') from exc

    @staticmethod
    def _decode(record, root, chat):
        if (not isinstance(record, dict) or record.get('version') != 1
                or record.get('shared_root_id') != root or record.get('chat_id') != chat):
            raise ValueError('control fence scope/version unverified')
        for key in ('subject_shared_task_ids', 'source_local_subject_task_ids'):
            value = record.get(key)
            if not isinstance(value, list) or not all(isinstance(v, str) and v for v in value) or len(set(value)) != len(value):
                raise ValueError('control fence subjects unverified')
            record[key] = tuple(value)
        fence = CancelFence(**record)
        if not all(isinstance(getattr(fence,k),str) and getattr(fence,k) for k in (
                'event_key','source_app_id','source_local_root_id','source_selected_local_task_id',
                'source_actor','source_message_id','authenticated_source_digest')):
            raise ValueError('control fence source unverified')
        if fence.source_selected_local_task_id not in fence.source_local_subject_task_ids:
            raise ValueError('control fence selected range unverified')
        if fence.selected_shared_task_id is not None and fence.selected_shared_task_id not in fence.subject_shared_task_ids:
            raise ValueError('control fence selected shared range unverified')
        return fence

    def read_fences(self, *, shared_root_id, chat_id):
        if not self.held(shared_root_id=shared_root_id, chat_id=chat_id):
            with self.gate(shared_root_id=shared_root_id, chat_id=chat_id):
                return self.read_fences(shared_root_id=shared_root_id, chat_id=chat_id)
        directory = self._controls(shared_root_id, chat_id)
        values = []
        for path in sorted(directory.iterdir()):
            if path.name.endswith('.intent.json'):
                fence = self._decode(self._read(path), shared_root_id, chat_id)
                if path.name != sha256(fence.event_key.encode()).hexdigest() + '.intent.json':
                    raise ValueError('control event path mismatch')
                values.append(fence)
        return tuple(values)

    def check(self, link):
        try:
            for fence in self.read_fences(shared_root_id=link.shared_root_id, chat_id=link.chat_id):
                whole_root = fence.source_selected_local_task_id == fence.source_local_root_id
                if (whole_root or link.shared_task_id in fence.subject_shared_task_ids
                        or link.shared_parent_task_id in fence.subject_shared_task_ids
                        or (link.app_id == fence.source_app_id and link.local_task_id in fence.source_local_subject_task_ids)):
                    return 'control_pending'
            return None
        except (OSError, ValueError, TypeError):
            return 'control_fence_unverified'

    def _note(self, fence, suffix, extra):
        if not self.held(shared_root_id=fence.shared_root_id, chat_id=fence.chat_id):
            raise OSError('root gate must precede completion')
        directory = self._controls(fence.shared_root_id, fence.chat_id)
        record = {'event_key': fence.event_key, 'intent_digest': sha256(_json(asdict(fence)).encode()).hexdigest(), **extra}
        return self._atomic(directory, sha256(fence.event_key.encode()).hexdigest() + '.' + suffix + '.json', record)

    def note_local_commit(self, fence, *, cancellation_digest):
        return self._note(fence, 'local-committed', {'cancellation_digest': cancellation_digest})

    def note_shared_mirror(self, fence):
        return self._note(fence, 'shared-mirrored', {})
