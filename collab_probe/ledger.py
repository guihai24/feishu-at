"""Durable adapter state; host and network side effects never run inside a transaction.

This schema intentionally does not promote the first-round probe journal to a
production ledger. Unknown side effects require reconciliation by an operator.
"""
from contextlib import contextmanager
from dataclasses import asdict
import json
import sqlite3
from threading import RLock, local
from uuid import uuid4

from .execution_wait import PeerWait
from .journal import encode
from .protocol import Envelope
from .transport import Outgoing


class LedgerError(ValueError):
    pass


class Ledger:
    def __init__(self, path):
        self.feedback = None
        self._lock = RLock()
        self._cancel_depth = local()
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA busy_timeout=5000")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS batches (
                parent TEXT, generation INTEGER, session TEXT NOT NULL, root TEXT NOT NULL,
                requester TEXT NOT NULL, scope TEXT NOT NULL, state TEXT NOT NULL,
                turn TEXT, PRIMARY KEY(parent,generation));
            CREATE TABLE IF NOT EXISTS children (
                child TEXT PRIMARY KEY, parent TEXT NOT NULL, generation INTEGER NOT NULL,
                worker TEXT NOT NULL, terminal TEXT,
                FOREIGN KEY(parent,generation) REFERENCES batches(parent,generation));
            CREATE TABLE IF NOT EXISTS receipts (
                scope TEXT, message TEXT, event TEXT, payload TEXT NOT NULL,
                PRIMARY KEY(scope,message), UNIQUE(scope,event));
            CREATE TABLE IF NOT EXISTS message_aliases (
                scope TEXT, message TEXT, event TEXT, payload TEXT NOT NULL,
                PRIMARY KEY(scope,message));
            CREATE INDEX IF NOT EXISTS alias_event ON message_aliases(scope,event);
            CREATE TABLE IF NOT EXISTS sends (
                event TEXT PRIMARY KEY, envelope TEXT NOT NULL, request TEXT NOT NULL,
                state TEXT NOT NULL, message TEXT);
            CREATE TABLE IF NOT EXISTS dispatch_enrollments (
                local_child_id TEXT PRIMARY KEY, parent TEXT NOT NULL, generation INTEGER NOT NULL,
                shared_task_id TEXT NOT NULL UNIQUE, event_id TEXT NOT NULL UNIQUE,
                parent_attempt TEXT NOT NULL, state TEXT NOT NULL, lease_json TEXT,
                evidence_code TEXT NOT NULL DEFAULT '');
            CREATE TABLE IF NOT EXISTS quarantine (
                id INTEGER PRIMARY KEY, digest TEXT NOT NULL, reason TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS jobs (
                task TEXT PRIMARY KEY, scope TEXT NOT NULL, payload TEXT NOT NULL,
                session TEXT, state TEXT NOT NULL, report TEXT);
            CREATE TABLE IF NOT EXISTS completions (
                parent TEXT, generation INTEGER, final_response TEXT,
                PRIMARY KEY(parent,generation),
                FOREIGN KEY(parent,generation) REFERENCES batches(parent,generation));
            CREATE TABLE IF NOT EXISTS wakes (
                parent TEXT, generation INTEGER, state TEXT NOT NULL,
                PRIMARY KEY(parent,generation),
                FOREIGN KEY(parent,generation) REFERENCES batches(parent,generation));
            CREATE TABLE IF NOT EXISTS executions (
                task TEXT PRIMARY KEY REFERENCES jobs(task), attempt TEXT NOT NULL,
                state TEXT NOT NULL, final_response TEXT, history TEXT NOT NULL DEFAULT '[]');
            CREATE TABLE IF NOT EXISTS peer_waits (
                task TEXT NOT NULL REFERENCES jobs(task), generation INTEGER NOT NULL,
                attempt TEXT NOT NULL, session TEXT NOT NULL, state TEXT NOT NULL,
                PRIMARY KEY(task,generation));
            CREATE TABLE IF NOT EXISTS approval_processes (
                task TEXT NOT NULL REFERENCES jobs(task), attempt TEXT NOT NULL,
                engine_kind TEXT NOT NULL, engine_session TEXT NOT NULL, process_key TEXT NOT NULL,
                generation INTEGER NOT NULL, cwd TEXT NOT NULL, boundary_json TEXT NOT NULL,
                PRIMARY KEY(task,attempt,process_key,generation));
            CREATE TABLE IF NOT EXISTS approval_waits (
                operation_key TEXT PRIMARY KEY, task TEXT NOT NULL REFERENCES jobs(task),
                attempt TEXT NOT NULL, session TEXT NOT NULL, engine_session TEXT NOT NULL,
                process_key TEXT NOT NULL, generation INTEGER NOT NULL,
                kind TEXT NOT NULL, reason TEXT NOT NULL, state TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS approval_owner_obstacles (
                task_id TEXT NOT NULL REFERENCES jobs(task), attempt TEXT NOT NULL,
                process_key TEXT NOT NULL, request_id_json TEXT NOT NULL, engine_kind TEXT NOT NULL,
                engine_session TEXT NOT NULL, operation_digest TEXT, reason TEXT NOT NULL, created_at REAL NOT NULL,
                PRIMARY KEY(task_id,attempt,process_key,request_id_json));
            CREATE TABLE IF NOT EXISTS execution_blocks (
                task TEXT NOT NULL, attempt TEXT NOT NULL, reason TEXT NOT NULL,
                PRIMARY KEY(task,attempt,reason));
            CREATE TABLE IF NOT EXISTS execution_sessions (
                task TEXT PRIMARY KEY REFERENCES jobs(task), attempt TEXT NOT NULL,
                host_session TEXT NOT NULL, native_session TEXT NOT NULL, native_turn TEXT);
            CREATE TABLE IF NOT EXISTS native_session_claims (
                native_session TEXT PRIMARY KEY, task TEXT NOT NULL REFERENCES jobs(task),
                attempt TEXT NOT NULL, directory_owner TEXT NOT NULL, confirmed INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS local_peer_links (
                task TEXT PRIMARY KEY REFERENCES jobs(task), root_id TEXT,
                shared_task_id TEXT, short_tag TEXT, source_message_id TEXT NOT NULL,
                peer_alias TEXT NOT NULL, source_app_id TEXT, chat_id TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS task_dispatch_restrictions (
                task TEXT PRIMARY KEY REFERENCES jobs(task), reason TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS peer_reconciliations (
                task TEXT PRIMARY KEY REFERENCES jobs(task), reason TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS roots (
                task TEXT PRIMARY KEY REFERENCES jobs(task), requester TEXT, request TEXT,
                state TEXT NOT NULL DEFAULT 'pending', message TEXT);
            CREATE TABLE IF NOT EXISTS capabilities (digest TEXT PRIMARY KEY, context TEXT);
            CREATE TABLE IF NOT EXISTS runtime_identity (scope TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS root_aborts (
                scope TEXT, root TEXT, utc TEXT NOT NULL, reason TEXT NOT NULL,
                prior TEXT NOT NULL, PRIMARY KEY(scope,root));
            CREATE TABLE IF NOT EXISTS human_task_cancellations (
                event_key TEXT PRIMARY KEY, app_id TEXT NOT NULL, chat_id TEXT NOT NULL,
                actor TEXT NOT NULL, source_message_id TEXT NOT NULL, root_id TEXT NOT NULL,
                selected_task_id TEXT NOT NULL, reason TEXT NOT NULL, created_at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS local_task_stops (
                task_id TEXT PRIMARY KEY, root_id TEXT NOT NULL, event_key TEXT NOT NULL,
                terminal_kind TEXT NOT NULL, reason TEXT NOT NULL, stop_state TEXT NOT NULL,
                owner_attempt TEXT, owner_generation INTEGER, evidence_code TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS local_child_outcomes (
                child TEXT PRIMARY KEY, parent TEXT NOT NULL, generation INTEGER NOT NULL,
                event_key TEXT NOT NULL, kind TEXT NOT NULL, reason TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS task_links (
                local_task_id TEXT PRIMARY KEY, app_id TEXT NOT NULL, chat_id TEXT NOT NULL,
                local_root_id TEXT NOT NULL, shared_root_id TEXT NOT NULL,
                shared_task_id TEXT, shared_parent_task_id TEXT,
                source_app_id TEXT NOT NULL, source_message_id TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS root_channels (
                task TEXT PRIMARY KEY REFERENCES roots(task),
                chat_id TEXT NOT NULL,
                chat_type TEXT NOT NULL,
                source_message_id TEXT,
                parent_message_id TEXT,
                thread_key TEXT,
                reset_session INTEGER NOT NULL DEFAULT 0,
                parent_session_task TEXT,
                parent_engine_session TEXT,
                engine_session TEXT);
            CREATE INDEX IF NOT EXISTS root_channels_source ON root_channels(source_message_id);
            CREATE TABLE IF NOT EXISTS conversation_sessions (
                thread_key TEXT PRIMARY KEY,
                session_task TEXT NOT NULL,
                engine_session TEXT NOT NULL,
                updated_at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS conversation_prefs (
                thread_key TEXT PRIMARY KEY,
                cwd TEXT,
                updated_at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS conversation_model_prefs (
                thread_key TEXT PRIMARY KEY,
                model TEXT,
                reasoning_effort TEXT,
                updated_at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS team_bindings (
                alias TEXT PRIMARY KEY,
                open_id TEXT NOT NULL,
                display_name TEXT NOT NULL,
                source TEXT NOT NULL DEFAULT 'config',
                chat_ids TEXT NOT NULL DEFAULT '[]',
                active INTEGER NOT NULL DEFAULT 1,
                updated_at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS discovered_bots (
                open_id TEXT PRIMARY KEY,
                display_name TEXT NOT NULL,
                last_chat_id TEXT NOT NULL,
                chat_ids TEXT NOT NULL DEFAULT '[]',
                last_seen_at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS authorized_chats (
                chat_id TEXT PRIMARY KEY,
                label TEXT NOT NULL DEFAULT '',
                enabled INTEGER NOT NULL DEFAULT 1,
                updated_at REAL NOT NULL);
        """)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.db.close()

    @contextmanager
    def transaction(self):
        with self._lock:
            nested = self.db.in_transaction
            savepoint = "nested_" + uuid4().hex
            self.db.execute(f"SAVEPOINT {savepoint}" if nested else "BEGIN IMMEDIATE")
            try:
                yield
                self.db.execute(f"RELEASE SAVEPOINT {savepoint}" if nested else "COMMIT")
            except BaseException:
                if nested:
                    self.db.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
                    self.db.execute(f"RELEASE SAVEPOINT {savepoint}")
                elif self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise

    def _feedback(self, method, *args):
        """Optional identity-only intent; a failed intent cannot undo business state."""
        if self.feedback is None:
            return
        try:
            with self.transaction():
                getattr(self.feedback, method)(*args)
        except Exception:
            # Feedback persistence is ancillary. Never expose external data here.
            pass

    def _feedback_stage(self, task, stage, version):
        self._feedback('stage_task', task, stage, f'lifecycle:{task}:{stage}:{version}')

    def _feedback_block(self, task, category, version):
        self._feedback('block_task', task, f'lifecycle:{task}:blocked:{category}:{version}', category)

    def _feedback_report(self, event):
        row = self.db.execute('SELECT envelope FROM sends WHERE event=?', (event,)).fetchone()
        if row is None:
            return None
        envelope = Envelope(**json.loads(row['envelope']))
        if envelope.kind not in {'result', 'failed'}:
            return None
        tables = {'jobs'}
        if self.db.execute("SELECT 1 FROM sqlite_master WHERE name='muse_tasks'").fetchone():
            tables.add('muse_tasks')
        for table in tables:
            report = self.db.execute(f'SELECT report FROM {table} WHERE task=?', (envelope.task_id,)).fetchone()
            if report and report['report'] == row['envelope']:
                return envelope
        return None

    def _feedback_sent(self, event):
        if self.feedback is None:
            return
        try:
            with self.transaction():
                report = self._feedback_report(event)
                if report:
                    stage = 'delivered' if report.kind == 'result' else 'failed_delivered'
                    self._feedback_stage(report.task_id, stage, event)
        except Exception:
            pass

    def _feedback_send_unknown(self, event):
        if self.feedback is None:
            return
        try:
            with self.transaction():
                row = self.db.execute('SELECT envelope FROM sends WHERE event=?', (event,)).fetchone()
                envelope = Envelope(**json.loads(row['envelope']))
                task = envelope.task_id if envelope.kind != 'dispatch' else envelope.parent_task_id
                if task:
                    self._feedback_block(task, 'delivery_unknown', event)
        except Exception:
            pass

    def _batch(self, parent, generation):
        row = self.db.execute("SELECT * FROM batches WHERE parent=? AND generation=?",
                              (parent, generation)).fetchone()
        if row is None:
            raise LedgerError("missing parent generation")
        return row

    def begin(self, parent, session, root, requester, scope):
        if not self.ensure_peer_attribution(parent):
            raise LedgerError('peer attribution requires reconciliation')
        if not all(isinstance(v, str) and v for v in (parent, session, root, requester, scope)):
            raise LedgerError("missing task binding")
        with self.transaction():
            if self.is_task_stopped(parent):
                raise LedgerError('cancelled task cannot open new batch')
            self.ensure_root_open(scope, root)
            old = self.db.execute("SELECT * FROM batches WHERE parent=? ORDER BY generation DESC LIMIT 1",
                                  (parent,)).fetchone()
            if old:
                if old["state"] != "delivered":
                    raise LedgerError("previous generation is not delivered")
                if (old["session"], old["root"], old["requester"], old["scope"]) != (session, root, requester, scope):
                    raise LedgerError("immutable parent binding mismatch")
            generation = old["generation"] + 1 if old else 1
            self.db.execute("INSERT INTO batches VALUES (?,?,?,?,?,?,?,NULL)",
                            (parent, generation, session, root, requester, scope, "collecting"))
            return generation

    def _queue(self, envelope, request):
        self.ensure_root_open(f'{request.app_id}:{request.chat_id}', envelope.root_task_id)
        if self.is_task_stopped(envelope.task_id) or self.is_task_stopped(envelope.parent_task_id):
            raise LedgerError('cancelled task cannot queue output')
        payload = encode(envelope)
        serialized = json.dumps(asdict(request), sort_keys=True, ensure_ascii=False)
        old = self.db.execute("SELECT * FROM sends WHERE event=?", (envelope.event_id,)).fetchone()
        if old:
            if (old["envelope"], old["request"]) != (payload, serialized):
                raise LedgerError("outgoing identity conflict")
            return
        self.db.execute("INSERT INTO sends VALUES (?,?,?,'pending',NULL)",
                        (envelope.event_id, payload, serialized))

    def add_child(self, parent, generation, envelope, request):
        envelope.validate()
        with self.transaction():
            binding = self._batch(parent, generation)
            if binding["state"] != "collecting":
                raise LedgerError("waiting set is sealed")
            if (envelope.kind, envelope.parent_task_id, envelope.root_task_id,
                envelope.from_agent, envelope.reply_to_agent) != (
                    "dispatch", parent, binding["root"], binding["requester"], binding["requester"]):
                raise LedgerError("dispatch binding mismatch")
            if f"{request.app_id}:{request.chat_id}" != binding["scope"]:
                raise LedgerError("request application or group mismatch")
            # Child IDs identify one dispatch across all recovery generations.
            if self.db.execute("SELECT 1 FROM children WHERE child=?", (envelope.task_id,)).fetchone():
                raise LedgerError("child task already assigned")
            self.db.execute("INSERT INTO children VALUES (?,?,?,?,NULL)",
                            (envelope.task_id, parent, generation, envelope.to_agent))
            self._queue(envelope, request)

    def enroll_queued_child(self, parent, generation, envelope, request, *, shared_task_id):
        """The dependency and queued outbox are one local commit, never pending."""
        envelope.validate()
        if not shared_task_id:
            raise LedgerError('shared queue identity required')
        with self.transaction():
            binding=self._batch(parent,generation)
            if binding['state']!='collecting' or self.is_task_stopped(parent):
                raise LedgerError('waiting set is sealed or cancelled')
            if (envelope.kind,envelope.parent_task_id,envelope.root_task_id,envelope.from_agent,envelope.reply_to_agent) != (
                    'dispatch',parent,binding['root'],binding['requester'],binding['requester']):
                raise LedgerError('dispatch binding mismatch')
            if f'{request.app_id}:{request.chat_id}'!=binding['scope']:
                raise LedgerError('request application or group mismatch')
            self.ensure_root_open(binding['scope'],binding['root'])
            job=self.job(parent,binding['session'])
            execution=self.execution(parent)
            if not execution or not execution['attempt'] or job['state']!='bound':
                raise LedgerError('original parent execution required')
            if self.db.execute('SELECT 1 FROM children WHERE child=?',(envelope.task_id,)).fetchone():
                raise LedgerError('child task already assigned')
            if self.db.execute('SELECT 1 FROM sends WHERE event=?',(envelope.event_id,)).fetchone():
                raise LedgerError('outgoing identity already assigned')
            self.db.execute('INSERT INTO children VALUES (?,?,?,?,NULL)',(envelope.task_id,parent,generation,envelope.to_agent))
            self.db.execute("INSERT INTO sends VALUES (?,?,?,'queued',NULL)",
                (envelope.event_id,encode(envelope),json.dumps(asdict(request),sort_keys=True,ensure_ascii=False)))
            self.db.execute("INSERT INTO dispatch_enrollments(local_child_id,parent,generation,shared_task_id,event_id,parent_attempt,state) VALUES (?,?,?,?,?,?,'prepared')",
                (envelope.task_id,parent,generation,shared_task_id,envelope.event_id,execution['attempt']))
            return True

    def dispatch_enrollment(self, local_child_id):
        with self._lock:
            row=self.db.execute('SELECT * FROM dispatch_enrollments WHERE local_child_id=?',(local_child_id,)).fetchone()
            return dict(row) if row else None

    def _queued_binding_unlocked(self, child, lease):
        from .shared_ledger import DispatchLease
        if not isinstance(lease,DispatchLease): return None
        record=self.dispatch_enrollment(child)
        if not record or record['state']!='enrolled' or record['shared_task_id']!=lease.task_id:
            return None
        item=self.db.execute('SELECT * FROM sends WHERE event=?',(record['event_id'],)).fetchone()
        link=self.task_link(child)
        if not item or not link: return None
        env=Envelope(**json.loads(item['envelope']));request=Outgoing(**json.loads(item['request']))
        batch=self._batch(record['parent'],record['generation'])
        relation=self.db.execute('SELECT * FROM children WHERE child=?',(child,)).fetchone()
        execution=self.execution(record['parent'])
        if (not relation or relation['parent']!=record['parent'] or relation['generation']!=record['generation']
                or env.task_id!=child or env.parent_task_id!=record['parent'] or env.event_id!=record['event_id']
                or env.root_task_id!=batch['root'] or link.local_root_id!=batch['root']
                or link.shared_task_id!=lease.task_id or (request.app_id,request.chat_id)!=(lease.source_app_id,lease.chat_id)
                or link.app_id!=lease.source_app_id or link.chat_id!=lease.chat_id
                or not execution or execution['attempt']!=record['parent_attempt']
                or batch['state']!='sealed' or self.is_task_stopped(child) or self.is_task_stopped(record['parent'])):
            return None
        return record,item

    def release_queued_send(self, local_child_id, *, lease):
        with self.transaction():
            pair=self._queued_binding_unlocked(local_child_id,lease)
            if not pair: return False
            record,item=pair
            if item['state']!='queued' or record['lease_json'] is not None: return False
            serialized=json.dumps(asdict(lease),sort_keys=True)
            self.db.execute('UPDATE dispatch_enrollments SET lease_json=? WHERE local_child_id=?',(serialized,local_child_id))
            return bool(self.db.execute("UPDATE sends SET state='pending' WHERE event=? AND state='queued'",(record['event_id'],)).rowcount)

    def claim_queued_outgoing(self, local_child_id, *, lease):
        with self.transaction():
            pair=self._queued_binding_unlocked(local_child_id,lease)
            if not pair: return None
            record,item=pair
            if record['lease_json']!=json.dumps(asdict(lease),sort_keys=True) or item['state']!='pending': return None
            if not self.db.execute("UPDATE sends SET state='sending' WHERE event=? AND state='pending'",(record['event_id'],)).rowcount:
                return None
            value=self._outgoing_view(item);value['state']='sending'
            return value

    def _maybe_ready(self, parent, generation):
        binding = self._batch(parent, generation)
        children = self.db.execute("SELECT terminal, child FROM children WHERE parent=? AND generation=?",
                                   (parent, generation)).fetchall()
        if not self.is_task_stopped(parent) and binding["state"] == "sealed" and children and all(
                c['terminal'] is not None or self.db.execute('SELECT 1 FROM local_child_outcomes WHERE child=?', (c['child'],)).fetchone()
                for c in children):
            self.db.execute("UPDATE batches SET state='ready' WHERE parent=? AND generation=?",
                            (parent, generation))

    def seal(self, parent, generation):
        with self.transaction():
            binding = self._batch(parent, generation)
            if binding["state"] != "collecting":
                raise LedgerError("generation already sealed")
            if not self.db.execute("SELECT 1 FROM children WHERE parent=? AND generation=?",
                                   (parent, generation)).fetchone():
                raise LedgerError("empty waiting set")
            self.db.execute("UPDATE batches SET state='sealed' WHERE parent=? AND generation=?",
                            (parent, generation))
            self._maybe_ready(parent, generation)
            if self._batch(parent, generation)['state'] == 'sealed':
                self._feedback_stage(parent, 'waiting', generation)

    def _duplicate(self, scope, message, envelope):
        if not scope or not message:
            raise LedgerError("missing trusted message identity")
        old = self.db.execute("""SELECT payload FROM receipts WHERE scope=? AND (message=? OR event=?)
                                UNION ALL SELECT payload FROM message_aliases WHERE scope=? AND (message=? OR event=?)""",
                              (scope, message, envelope.event_id, scope, message, envelope.event_id)).fetchall()
        payload = encode(envelope)
        if any(row["payload"] != payload for row in old):
            raise LedgerError("conflicting duplicate identity")
        if old:
            # The same event may be observed under another message ID. Preserve
            # that identity too, so a later changed packet cannot reuse it.
            self.db.execute("INSERT OR IGNORE INTO message_aliases VALUES (?,?,?,?)",
                            (scope, message, envelope.event_id, payload))
        return bool(old)

    def has_message_receipt(self, scope: str, message: str) -> bool:
        if not scope or not message:
            return False
        with self._lock:
            row = self.db.execute(
                """SELECT 1 FROM receipts WHERE scope=? AND message=?
                   UNION ALL SELECT 1 FROM message_aliases WHERE scope=? AND message=?
                   LIMIT 1""",
                (scope, message, scope, message),
            ).fetchone()
            return row is not None

    def _receipt(self, scope, message, envelope):
        if not scope or not message:
            raise LedgerError("missing trusted message identity")
        self.db.execute("INSERT INTO receipts VALUES (?,?,?,?)",
                        (scope, message, envelope.event_id, encode(envelope)))
        self._feedback('register_receipt', message, envelope)

    def accept(self, scope, message, envelope, *, audit_only=False):
        envelope.validate()
        if envelope.kind not in {"result", "failed"}:
            raise LedgerError("terminal child control required")
        with self.transaction():
            if self.db.execute('SELECT 1 FROM root_aborts WHERE scope=? AND root=?', (scope, envelope.root_task_id)).fetchone():
                raise LedgerError('root was explicitly terminated by the operator')
            child = self.db.execute("SELECT * FROM children WHERE child=?", (envelope.task_id,)).fetchone()
            if child is None:
                raise LedgerError("unassigned child")
            parent, generation = child["parent"], child["generation"]
            binding = self._batch(parent, generation)
            if (scope, envelope.parent_task_id, envelope.root_task_id,
                envelope.from_agent, envelope.to_agent, envelope.reply_to_agent) != (
                    binding["scope"], parent, binding["root"], child["worker"],
                    binding["requester"], binding["requester"]):
                raise LedgerError("terminal relationship mismatch")
            if self._duplicate(scope, message, envelope):
                return False
            if child["terminal"] is not None:
                old = json.loads(child["terminal"])
                new = asdict(envelope)
                old.pop("event_id"); new.pop("event_id")
                if old != new:
                    raise LedgerError("conflicting terminal child")
                self._receipt(scope, message, envelope)
                return False
            self._receipt(scope, message, envelope)
            if audit_only or self.is_task_stopped(envelope.task_id) or self.db.execute('SELECT 1 FROM local_child_outcomes WHERE child=?', (envelope.task_id,)).fetchone():
                return False  # Late genuine results remain receipts; first terminal fact wins.
            self.db.execute("UPDATE children SET terminal=? WHERE child=?", (encode(envelope), envelope.task_id))
            self._maybe_ready(parent, generation)
            return True

    def _view(self, row):
        value = dict(row)
        children = self.db.execute("SELECT terminal, child FROM children WHERE parent=? AND generation=? ORDER BY child",
                                   (row["parent"], row["generation"])).fetchall()
        results = []
        for child in children:
            if child['terminal']:
                results.append(json.loads(child['terminal']))
            else:
                control = self.db.execute('SELECT * FROM local_child_outcomes WHERE child=?', (child['child'],)).fetchone()
                if control:
                    results.append({'task_id': child['child'], 'parent_task_id': row['parent'],
                        'root_task_id': row['root'], 'kind': control['kind'], 'source': 'host_lifecycle', 'reason': control['reason']})
        value["body"] = json.dumps(results, ensure_ascii=False)
        completed = self.db.execute("SELECT final_response FROM completions WHERE parent=? AND generation=?",
                                    (row["parent"], row["generation"])).fetchone()
        value["final_response"] = completed["final_response"] if completed else None
        return value

    def batch(self, parent, generation):
        with self._lock:
            return self._view(self._batch(parent, generation))

    def ready(self):
        with self._lock:
            return [self._view(row) for row in self.db.execute(
                "SELECT * FROM batches WHERE state='ready' ORDER BY parent,generation").fetchall()]

    def _transition(self, parent, generation, expected, state, turn=None):
        with self.transaction():
            row = self._batch(parent, generation)
            if row["state"] != expected:
                raise LedgerError("invalid recovery transition")
            self.db.execute("UPDATE batches SET state=?,turn=COALESCE(?,turn) WHERE parent=? AND generation=?",
                            (state, turn, parent, generation))
            return self._view(self._batch(parent, generation))

    def claim_resume(self, parent, generation):
        return self._transition(parent, generation, "ready", "starting")

    def record_turn(self, parent, generation, turn):
        if not turn:
            raise LedgerError("missing actual turn id")
        self._transition(parent, generation, "starting", "inflight", turn)

    def finish_resume(self, parent, generation, *, final_response=None):
        with self.transaction():
            if self._batch(parent, generation)["state"] != "inflight":
                raise LedgerError("invalid recovery completion")
            self.db.execute("INSERT INTO completions VALUES (?,?,?)", (parent, generation, final_response))
            self.db.execute("UPDATE batches SET state='delivered' WHERE parent=? AND generation=?", (parent, generation))

    def unknown_resume(self, parent, generation):
        with self.transaction():
            self._batch(parent, generation)
            self.db.execute("UPDATE batches SET state='unknown' WHERE parent=? AND generation=? AND state IN ('starting','inflight')",
                            (parent, generation))

    def read_results(self, parent, generation):
        """A real Hermes tool read; no fabricated SDK turn ID or role injection."""
        with self.transaction():
            binding = self._batch(parent, generation)
            if binding["state"] not in {"ready", "delivered"}:
                raise LedgerError("results unavailable")
            self.db.execute("UPDATE batches SET state='delivered' WHERE parent=? AND generation=?",
                            (parent, generation))
            return self._view(self._batch(parent, generation))

    def _outgoing_view(self, row):
        return {"event_id": row["event"], "state": row["state"], "message_id": row["message"],
                "request": Outgoing(**json.loads(row["request"])),
                "envelope": Envelope(**json.loads(row["envelope"]))}

    def outgoing(self):
        with self._lock:
            return [self._outgoing_view(row) for row in self.db.execute("SELECT * FROM sends ORDER BY rowid")]

    def claim_outgoing(self):
        with self.transaction():
            row = None
            for candidate in self.db.execute("SELECT * FROM sends WHERE state='pending' AND NOT EXISTS (SELECT 1 FROM dispatch_enrollments e WHERE e.event_id=sends.event) ORDER BY rowid").fetchall():
                envelope = json.loads(candidate['envelope'])
                task = envelope.get('parent_task_id') if envelope['kind'] == 'dispatch' else envelope['task_id']
                if not self.is_task_stopped(envelope['task_id']) and not self.is_task_stopped(task) and self.ensure_peer_attribution(task):
                    row = candidate
                    break
            if row is None:
                return None
            self.db.execute("UPDATE sends SET state='sending' WHERE event=?", (row["event"],))
            value = self._outgoing_view(row)
            value["state"] = "sending"
            return value

    def finish_send(self, event, message):
        if not message:
            raise LedgerError("missing send receipt")
        with self.transaction():
            changed = self.db.execute("UPDATE sends SET state='sent',message=? WHERE event=? AND state='sending'",
                                      (message, event)).rowcount
            if changed != 1:
                raise LedgerError("invalid send transition")
            self._feedback_sent(event)

    def unknown_send(self, event):
        with self.transaction():
            changed = self.db.execute("UPDATE sends SET state='unknown' WHERE event=? AND state='sending'", (event,)).rowcount
            if changed:
                self._feedback_send_unknown(event)
                row = self.db.execute('SELECT envelope FROM sends WHERE event=?', (event,)).fetchone()
                envelope = json.loads(row['envelope'])
                parent = envelope.get('parent_task_id')
                if envelope.get('kind') == 'dispatch' and parent:
                    execution = self.db.execute('SELECT attempt FROM executions WHERE task=?', (parent,)).fetchone()
                    if execution:
                        self.block_execution(parent, execution['attempt'], 'delivery_unknown')

    def recover_interrupted(self):
        """Call only at exclusive service startup, never during a live delivery."""
        with self.transaction():
            self.db.execute("UPDATE batches SET state='unknown' WHERE state IN ('starting','inflight')")
            self.db.execute("UPDATE sends SET state='unknown' WHERE state='sending'")
            self.db.execute("UPDATE roots SET state='unknown' WHERE state='sending'")
            self.db.execute("UPDATE wakes SET state='unknown' WHERE state='starting'")
            for row in self.db.execute("SELECT task,attempt FROM executions WHERE state IN ('starting','bound')").fetchall():
                self.block_execution(row['task'], row['attempt'], 'process_interrupted')

    def claim_wake(self, parent, generation):
        with self.transaction():
            if self._batch(parent, generation)["state"] != "ready":
                return False
            old = self.db.execute("SELECT state FROM wakes WHERE parent=? AND generation=?", (parent, generation)).fetchone()
            if old and old["state"] != "refused":
                return False
            self.db.execute("INSERT INTO wakes VALUES (?,?,'starting') ON CONFLICT(parent,generation) DO UPDATE SET state='starting'",
                            (parent, generation))
            return True

    def finish_wake(self, parent, generation, state):
        if state not in {"queued", "refused", "unknown"}:
            raise LedgerError("invalid wake state")
        with self.transaction():
            self.db.execute("UPDATE wakes SET state=? WHERE parent=? AND generation=? AND state='starting'",
                            (state, parent, generation))

    def quarantine(self, digest, reason):
        with self.transaction():
            self.db.execute("INSERT INTO quarantine(digest,reason) VALUES (?,?)", (digest, reason))

    def intake_dispatch(self, scope, message, envelope):
        envelope.validate()
        if envelope.kind != "dispatch" or envelope.reply_to_agent != envelope.from_agent:
            raise LedgerError("dispatch direct requester mismatch")
        with self.transaction():
            self.ensure_root_open(scope, envelope.root_task_id)
            if self._duplicate(scope, message, envelope):
                return False
            old = self.db.execute("SELECT * FROM jobs WHERE task=?", (envelope.task_id,)).fetchone()
            if old:
                if old["scope"] != scope or old["payload"] != encode(envelope):
                    raise LedgerError("immutable assignment mismatch")
                self._receipt(scope, message, envelope)
                return False
            self._receipt(scope, message, envelope)
            self.db.execute("INSERT INTO jobs VALUES (?,?,?,NULL,'pending',NULL)",
                            (envelope.task_id, scope, encode(envelope)))
            return True

    def jobs(self):
        with self._lock:
            return [dict(row) for row in self.db.execute("SELECT * FROM jobs ORDER BY rowid")]

    def job(self, task, session=None):
        with self._lock:
            row = self.db.execute("SELECT * FROM jobs WHERE task=?", (task,)).fetchone()
            if row is None or (session is not None and row["session"] != session):
                raise LedgerError("missing assignment or wrong host session")
            return dict(row)

    def bind_job(self, task, session):
        if not session:
            raise LedgerError("missing host session")
        with self.transaction():
            row = self.job(task)
            if row["session"] and row["session"] != session:
                raise LedgerError("immutable assignment session mismatch")
            self.db.execute("UPDATE jobs SET session=?,state='bound' WHERE task=? AND state='pending'",
                            (session, task))

    def queue_report(self, task, session, envelope, request):
        with self.transaction():
            row = self.job(task, session)
            assigned = Envelope(**json.loads(row["payload"]))
            if row["state"] not in {"bound", "report_queued"}:
                raise LedgerError("job not ready for report")
            if (envelope.task_id, envelope.parent_task_id, envelope.root_task_id,
                envelope.from_agent, envelope.to_agent, envelope.reply_to_agent) != (
                    task, assigned.parent_task_id, assigned.root_task_id,
                    assigned.to_agent, assigned.from_agent, assigned.from_agent):
                raise LedgerError("report assignment mismatch")
            if f"{request.app_id}:{request.chat_id}" != row["scope"]:
                raise LedgerError("report endpoint mismatch")
            if envelope.kind not in {"result", "failed"}:
                raise LedgerError("terminal report required")
            payload = encode(envelope)
            if row["report"] and row["report"] != payload:
                raise LedgerError("report already queued")
            self._queue(envelope, request)
            self.db.execute("UPDATE jobs SET state='report_queued',report=? WHERE task=?", (payload, task))

    def claim_job(self, task, attempt):
        if not attempt:
            raise LedgerError("missing execution attempt")
        with self.transaction():
            if self.is_task_stopped(task) or not self.ensure_peer_attribution(task):
                return False
            row = self.job(task)
            if row["state"] != "pending":
                return False
            if self.db.execute("SELECT 1 FROM executions WHERE task=?", (task,)).fetchone():
                return False
            self.db.execute("INSERT INTO executions(task,attempt,state) VALUES (?,?,'starting')", (task, attempt))
            self.db.execute("UPDATE jobs SET state='starting' WHERE task=?", (task,))
            return True

    def execution(self, task):
        with self._lock:
            row = self.db.execute("SELECT * FROM executions WHERE task=?", (task,)).fetchone()
            if row is None:
                raise LedgerError("missing execution")
            value = dict(row)
            value["history"] = json.loads(value["history"])
            return value

    def record_job_started(self, task, attempt, session):
        if not session:
            raise LedgerError("missing actual host session")
        with self.transaction():
            row = self.execution(task)
            job = self.job(task)
            if row["state"] != "starting" or row["attempt"] != attempt or job["state"] != "starting":
                raise LedgerError("invalid execution binding")
            if job["session"] is not None:
                raise LedgerError("execution session already bound")
            self.db.execute("UPDATE executions SET state='bound' WHERE task=?", (task,))
            self.db.execute("UPDATE jobs SET session=?,state='bound' WHERE task=?", (session, task))
            self._feedback_stage(task, 'accepted', attempt)

    def save_job_output(self, task, attempt, body, history, state):
        if state not in {"waiting", "completed"} or not isinstance(body, str) or not isinstance(history, list):
            raise LedgerError("invalid execution output")
        with self.transaction():
            row = self.execution(task)
            job = self.job(task)
            if row["state"] != "bound" or row["attempt"] != attempt:
                raise LedgerError("execution output cannot overwrite another attempt")
            if state == "waiting" and job["state"] == "report_queued":
                raise LedgerError("reported execution cannot keep waiting")
            self.db.execute("UPDATE executions SET state=?,final_response=?,history=? WHERE task=?",
                            (state, body, json.dumps(history, ensure_ascii=False), task))
            if state == "waiting":
                self.db.execute("UPDATE jobs SET state='waiting' WHERE task=?", (task,))
                self._feedback_stage(task, 'waiting', attempt)

    def valid_peer_wait(self, wait):
        if not isinstance(wait, PeerWait) or not self.ensure_peer_attribution(wait.task):
            return False
        with self._lock:
            try:
                job = self.job(wait.task, wait.session)
                execution = self.execution(wait.task)
                batch = self._batch(wait.task, wait.generation)
            except LedgerError:
                return False
            if (execution['attempt'] != wait.attempt
                    or execution['state'] not in {'bound', 'waiting'}
                    or job['state'] not in {'bound', 'waiting'}
                    or batch['session'] != wait.session or batch['scope'] != job['scope']
                    or batch['state'] not in {'collecting', 'sealed', 'ready'}):
                return False
            if self.db.execute("SELECT 1 FROM batches WHERE parent=? AND generation>?", (wait.task, wait.generation)).fetchone():
                return False
            if self.db.execute("""SELECT 1 FROM children c JOIN sends s
                    ON json_extract(s.envelope,'$.task_id')=c.child
                    WHERE c.parent=? AND s.state IN ('sending','unknown')""", (wait.task,)).fetchone():
                return False
            job_env = json.loads(job['payload'])
            if self.db.execute('SELECT 1 FROM root_aborts WHERE scope=? AND root=?',
                               (job['scope'], job_env['root_task_id'])).fetchone():
                return False
            return True

    def record_peer_wait(self, wait: PeerWait) -> bool:
        with self.transaction():
            if not self.valid_peer_wait(wait):
                return False
            old = self.db.execute('SELECT * FROM peer_waits WHERE task=? AND generation=?',
                                  (wait.task, wait.generation)).fetchone()
            if old:
                return False
            self.db.execute("INSERT INTO peer_waits VALUES (?,?,?,?,'waiting')",
                            (wait.task, wait.generation, wait.attempt, wait.session))
            self.db.execute("UPDATE executions SET state='waiting',final_response=NULL WHERE task=?", (wait.task,))
            self.db.execute("UPDATE jobs SET state='waiting' WHERE task=?", (wait.task,))
            self._feedback_stage(wait.task, 'waiting', wait.generation)
            return True

    def peer_wait(self, task):
        with self._lock:
            row = self.db.execute('SELECT * FROM peer_waits WHERE task=? ORDER BY generation DESC LIMIT 1', (task,)).fetchone()
            return dict(row) if row else None

    def block_execution(self, task: str, attempt: str, reason: str) -> bool:
        if not isinstance(reason, str) or not reason:
            raise LedgerError('concrete block reason required')
        with self.transaction():
            row = self.execution(task)
            if row['attempt'] != attempt or row['state'] not in {'starting', 'bound', 'waiting', 'blocked', 'unknown'}:
                return False
            self.db.execute('INSERT OR IGNORE INTO execution_blocks VALUES (?,?,?)', (task, attempt, reason))
            self.db.execute("UPDATE executions SET state='blocked' WHERE task=?", (task,))
            self.db.execute("UPDATE jobs SET state='blocked' WHERE task=?", (task,))
            self._feedback_block(task, reason, attempt)
            return True

    def record_approval_wait(self, wait):
        from .approval_state import ApprovalWait
        if not isinstance(wait, ApprovalWait):
            return False
        with self.transaction():
            execution, job = self.execution(wait.task), self.job(wait.task)
            native = self.execution_session(wait.task)
            if (execution['attempt'] != wait.attempt or execution['state'] not in {'bound', 'waiting'}
                    or job['session'] != wait.session or job['state'] not in {'bound', 'waiting'}
                    or not native or native['native_session'] != wait.engine_session):
                return False
            old = self.db.execute('SELECT * FROM approval_waits WHERE operation_key=?', (wait.operation_key,)).fetchone()
            values = (wait.operation_key, wait.task, wait.attempt, wait.session, wait.engine_session,
                      wait.process_key, wait.generation)
            if old:
                return tuple(old[k] for k in ('operation_key','task','attempt','session','engine_session','process_key','generation')) == values and old['state'] == 'waiting'
            self.db.execute("INSERT INTO approval_waits VALUES (?,?,?,?,?,?,?,'waiting_user','approval_pending','waiting')", values)
            self.db.execute("UPDATE executions SET state='waiting',final_response=NULL WHERE task=?", (wait.task,))
            self.db.execute("UPDATE jobs SET state='waiting' WHERE task=?", (wait.task,))
            self._feedback_stage(wait.task, 'waiting', wait.operation_key)
            return True

    def approval_wait(self, task):
        with self._lock:
            row = self.db.execute('SELECT * FROM approval_waits WHERE task=? ORDER BY rowid DESC LIMIT 1', (task,)).fetchone()
            return dict(row) if row else None

    def owner_obstacles(self, task):
        with self._lock:
            return [dict(row) for row in self.db.execute('SELECT * FROM approval_owner_obstacles WHERE task_id=?', (task,)).fetchall()]

    def resume_approval_wait(self, wait):
        with self.transaction():
            execution = self.execution(wait.task)
            if execution['attempt'] != wait.attempt or execution['state'] not in {'bound', 'waiting'}:
                return False
            self.db.execute("UPDATE approval_waits SET state='resumed',reason='decision_response_written' WHERE operation_key=?", (wait.operation_key,))
            self.db.execute("UPDATE executions SET state='bound' WHERE task=?", (wait.task,))
            self.db.execute("UPDATE jobs SET state='bound' WHERE task=?", (wait.task,))
            return True

    def native_session_claim(self, native_session):
        with self._lock:
            row = self.db.execute('SELECT * FROM native_session_claims WHERE native_session=?', (native_session,)).fetchone()
            return dict(row) if row else None

    def claim_native_session(self, task, attempt, native_session, *, session_task):
        """Reserve actual native identity before resume; no lease expiry or model API.

        Directory owner is immutable provenance, while the logical holder follows
        exact execution attempts. Historical sessions also protect migrated waits.
        Only a proven completed holder makes a claim available to another task.
        """
        if not all(isinstance(v, str) and v for v in (task, attempt, native_session, session_task)):
            raise LedgerError('concrete native session ownership required')
        with self.transaction():
            execution = self.execution(task)
            if execution['attempt'] != attempt or execution['state'] not in {'starting', 'bound', 'waiting'}:
                return False
            own = self.db.execute('SELECT * FROM native_session_claims WHERE task=? AND attempt=?', (task, attempt)).fetchone()
            if own and (own['native_session'], own['directory_owner']) != (native_session, session_task):
                return False
            claim = self.native_session_claim(native_session)
            if claim:
                if claim['directory_owner'] != session_task:
                    return False
                if (claim['task'], claim['attempt']) != (task, attempt):
                    prior = self.db.execute('SELECT * FROM executions WHERE task=?', (claim['task'],)).fetchone()
                    if prior is None or prior['attempt'] != claim['attempt'] or prior['state'] != 'completed':
                        return False
            # Old databases had no reservations. Their actual session bindings
            # still hold indefinitely while any exact attempt is unfinished.
            for binding in self.db.execute("""SELECT s.task,s.attempt,e.attempt AS current_attempt,e.state
                    FROM execution_sessions s LEFT JOIN executions e ON e.task=s.task
                    WHERE s.native_session=?""", (native_session,)).fetchall():
                if (binding['task'], binding['attempt']) == (task, attempt):
                    continue
                if binding['attempt'] != binding['current_attempt'] or binding['state'] != 'completed':
                    return False
            if session_task != task:
                owner = self.db.execute('SELECT * FROM executions WHERE task=?', (session_task,)).fetchone()
                owner_session = self.execution_session(session_task)
                if (owner is None or owner['state'] != 'completed' or owner_session is None
                        or owner_session['attempt'] != owner['attempt'] or owner_session['native_session'] != native_session):
                    return False
            self.db.execute("""INSERT INTO native_session_claims VALUES (?,?,?,?,0)
                ON CONFLICT(native_session) DO UPDATE SET task=excluded.task,attempt=excluded.attempt,
                    confirmed=CASE WHEN task=excluded.task AND attempt=excluded.attempt THEN confirmed ELSE 0 END""",
                (native_session, task, attempt, session_task))
            return True

    def record_execution_session(self, task, attempt, native_session, native_turn=None, *, session_task=None):
        if not isinstance(native_session, str) or not native_session:
            raise LedgerError('actual native session required')
        with self.transaction():
            job, execution = self.job(task), self.execution(task)
            if execution['attempt'] != attempt or execution['state'] != 'bound':
                raise LedgerError('native session attempt mismatch')
            old = self.execution_session(task)
            if old and (old['attempt'], old['host_session'], old['native_session']) != (attempt, job['session'], native_session):
                raise LedgerError('native session cannot change during execution')
            owner = session_task or task
            if not self.claim_native_session(task, attempt, native_session, session_task=owner):
                raise LedgerError('native session ownership conflict')
            self.db.execute("UPDATE native_session_claims SET confirmed=1 WHERE native_session=? AND task=? AND attempt=?",
                            (native_session, task, attempt))
            self.db.execute("""INSERT INTO execution_sessions VALUES (?,?,?,?,?)
                ON CONFLICT(task) DO UPDATE SET native_turn=COALESCE(excluded.native_turn,native_turn)""",
                (task, attempt, job['session'], native_session, native_turn))
            self.record_root_engine_session(task, native_session, session_task=owner)

    def execution_session(self, task):
        with self._lock:
            row = self.db.execute('SELECT * FROM execution_sessions WHERE task=?', (task,)).fetchone()
            return dict(row) if row else None

    def record_peer_link(self, task, *, root_id=None, shared_task_id=None, short_tag=None,
                         source_message_id, peer_alias, source_app_id=None, chat_id):
        with self.transaction():
            self.job(task)
            values = (task, root_id, shared_task_id, short_tag, source_message_id, peer_alias, source_app_id, chat_id)
            old = self.peer_link(task)
            if old and tuple(old.values()) != values:
                raise LedgerError('immutable local peer linkage mismatch')
            self.db.execute('INSERT OR IGNORE INTO local_peer_links VALUES (?,?,?,?,?,?,?,?)', values)

    def peer_link(self, task):
        with self._lock:
            row = self.db.execute('SELECT * FROM local_peer_links WHERE task=?', (task,)).fetchone()
            return dict(row) if row else None

    def set_task_dispatch_restricted(self, task, reason: str):
        with self.transaction():
            self.db.execute(
                'INSERT OR REPLACE INTO task_dispatch_restrictions(task, reason) VALUES (?, ?)',
                (task, str(reason)),
            )

    def task_dispatch_restriction(self, task) -> str | None:
        with self._lock:
            row = self.db.execute(
                'SELECT reason FROM task_dispatch_restrictions WHERE task=?', (task,)
            ).fetchone()
            return str(row['reason']) if row else None

    def ensure_peer_attribution(self, task):
        """Quarantine missing legacy attribution; never infer it from mutable maps.

        Publication withholding is a separate fact from terminal execution history.
        Unknown tasks are ordinary coordinator outbox entries, not local peer jobs.
        """
        with self.transaction():
            row = self.db.execute('SELECT * FROM jobs WHERE task=?', (task,)).fetchone()
            if row is None:
                return True
            assignment = json.loads(row['payload'])
            channel = self.root_channel(assignment['root_task_id']) or self.root_channel(task)
            if not channel or not (channel['thread_key'] or '').startswith('peer:'):
                return True
            link = self.peer_link(channel['task'])
            reason = None
            if link is None:
                reason = 'missing_persistent_peer_link'
            elif (not channel['source_message_id']
                    or link['source_message_id'] != channel['source_message_id']
                    or link['chat_id'] != channel['chat_id']
                    or channel['thread_key'] != f"peer:{link['chat_id']}:{link['peer_alias']}"
                    or not link['peer_alias']
                    or row['scope'].split(':', 1)[-1] != channel['chat_id']
                    or (link['shared_task_id'] is not None and
                        not all(isinstance(link[k], str) and link[k] for k in ('shared_task_id', 'root_id', 'source_app_id')))):
                reason = 'inconsistent_persistent_peer_link'
            if reason is None:
                return True
            self.db.execute('INSERT OR IGNORE INTO peer_reconciliations VALUES (?,?)', (task, reason))
            execution = self.db.execute('SELECT * FROM executions WHERE task=?', (task,)).fetchone()
            if execution:
                self.block_execution(task, execution['attempt'], reason)
            elif row['state'] in {'pending', 'starting', 'bound', 'waiting', 'blocked', 'unknown'}:
                self.db.execute("UPDATE jobs SET state='blocked' WHERE task=?", (task,))
                self._feedback_block(task, reason, 'peer-attribution')
            return False

    def claim_job_resume(self, task):
        with self.transaction():
            if self.is_task_stopped(task) or not self.ensure_peer_attribution(task):
                return False
            row = self.execution(task)
            if row["state"] != "waiting" or self.job(task)["state"] != "waiting":
                return False
            checkpoint = self.peer_wait(task)
            if checkpoint is None or checkpoint['state'] != 'waiting':
                return False
            wait = PeerWait(task, checkpoint['attempt'], checkpoint['session'], checkpoint['generation'])
            if not self.valid_peer_wait(wait) or self._batch(task, wait.generation)['state'] != 'ready':
                return False
            changed = self.db.execute("UPDATE peer_waits SET state='claimed' WHERE task=? AND generation=? AND state='waiting'",
                                      (task, wait.generation)).rowcount
            if changed != 1:
                return False
            self.db.execute("UPDATE executions SET state='bound' WHERE task=?", (task,))
            self.db.execute("UPDATE jobs SET state='bound' WHERE task=?", (task,))
            return True

    def unknown_job(self, task):
        with self.transaction():
            changed = self.db.execute("UPDATE executions SET state='unknown' WHERE task=? AND state IN ('starting','bound')", (task,)).rowcount
            self.db.execute("UPDATE jobs SET state='unknown' WHERE task=? AND state IN ('starting','bound')", (task,))
            if changed:
                self._feedback_block(task, 'execution_unknown', self.execution(task)['attempt'])

    def task_batches(self, task):
        with self._lock:
            return [self._view(row) for row in self.db.execute("SELECT * FROM batches WHERE parent=? ORDER BY generation", (task,))]

    def bind_runtime(self, scope):
        with self.transaction():
            old = self.db.execute("SELECT scope FROM runtime_identity").fetchone()
            if old and old["scope"] != scope:
                raise LedgerError("state directory belongs to another application or group")
            self.db.execute("INSERT OR IGNORE INTO runtime_identity VALUES (?)", (scope,))

    def put_task_link(self, link):
        from .task_control import TaskLink
        if not isinstance(link, TaskLink) or not all((link.local_task_id, link.app_id, link.chat_id,
                link.local_root_id, link.shared_root_id, link.source_app_id, link.source_message_id)):
            raise LedgerError('complete trusted task link required')
        values = tuple(asdict(link).values())
        with self.transaction():
            old = self.task_link(link.local_task_id)
            if old:
                if old != link:
                    raise LedgerError('immutable task link conflict')
                return False
            if self.local_root_for(link.local_task_id) != link.local_root_id:
                raise LedgerError('task link parent/root mismatch')
            self.db.execute('INSERT INTO task_links VALUES (?,?,?,?,?,?,?,?,?)', values)
            return True

    def task_link(self, task_id):
        from .task_control import TaskLink
        with self._lock:
            row = self.db.execute('SELECT * FROM task_links WHERE local_task_id=?', (task_id,)).fetchone()
            return TaskLink(**dict(row)) if row else None

    def local_root_for(self, task):
        with self._lock:
            row = self.db.execute('SELECT payload FROM jobs WHERE task=?', (task,)).fetchone()
            if row:
                try:
                    return json.loads(row['payload'])['root_task_id']
                except (ValueError, TypeError, KeyError):
                    return None  # Identity cannot be inferred from corrupt persisted payload.
            row = self.db.execute('SELECT b.root FROM children c JOIN batches b USING(parent,generation) WHERE c.child=?', (task,)).fetchone()
            return row['root'] if row else None

    def task_stop(self, task):
        with self._lock:
            row = self.db.execute('SELECT * FROM local_task_stops WHERE task_id=?', (task,)).fetchone()
            return dict(row) if row else None

    def is_task_stopped(self, task):
        with self._lock:
            seen = set()
            while task and task not in seen:
                seen.add(task)
                if self.task_stop(task):
                    return True
                row = self.db.execute('SELECT payload FROM jobs WHERE task=?', (task,)).fetchone()
                if row:
                    task = json.loads(row['payload']).get('parent_task_id')
                else:
                    row = self.db.execute('SELECT parent FROM children WHERE child=?', (task,)).fetchone()
                    task = row['parent'] if row else None
            return False

    def task_cancellable(self, task):
        root = self.root(task)
        if root and root['state'] in {'sent', 'local', 'operator_aborted'}:
            return False
        if self.task_stop(task):
            return False
        row = self.db.execute('SELECT terminal FROM children WHERE child=?', (task,)).fetchone()
        if row and row['terminal']:
            return False
        return True

    def validate_cancel_source(self, source):
        identity = self.db.execute('SELECT scope FROM runtime_identity').fetchone()
        root, channel = self.root(source.root_id), self.root_channel(source.root_id)
        job = self.db.execute('SELECT * FROM jobs WHERE task=?', (source.root_id,)).fetchone()
        authenticated = self.db.execute("""SELECT * FROM approval_human_sources
            WHERE app_id=? AND chat_id=? AND user_id=? AND task_id=? AND root_id=? AND source_kind='human_root'""",
            (source.app_id, source.chat_id, source.actor, source.root_id, source.root_id)).fetchone()
        if (not identity or identity['scope'].split(':',1)[0] != source.app_id or not root or not channel or not job
                or root['requester'] != source.actor or channel['chat_id'] != source.chat_id
                or job['scope'] != (f'{source.app_id}:{source.chat_id}' if channel['chat_type']=='group' else identity['scope']) or not authenticated
                or authenticated['message_id'] != channel['source_message_id']
                or not self.has_message_receipt(job['scope'], channel['source_message_id'])
                or self.local_root_for(source.selected_task_id) != source.root_id
                or not all((source.event_key, source.source_message_id))):
            raise LedgerError('cancel owner, source, or exact scope unproven')
        if not self.task_cancellable(source.selected_task_id) and not self.task_stop(source.selected_task_id):
            raise LedgerError('published terminal task is immutable')
        old = self.db.execute('SELECT * FROM human_task_cancellations WHERE event_key=?', (source.event_key,)).fetchone()
        if old and any(old[k] != v for k,v in asdict(source).items()):
            raise LedgerError('cancel event identity conflict')

    def authenticated_source_digest(self, source):
        from hashlib import sha256
        with self._lock:
            self.validate_cancel_source(source)
            row = self.db.execute("SELECT * FROM approval_human_sources WHERE task_id=? AND source_kind='human_root'", (source.root_id,)).fetchone()
            facts = [asdict(source), dict(row), self.root(source.root_id)['requester'], self.root_channel(source.root_id)['source_message_id']]
            return sha256(json.dumps(facts, sort_keys=True, separators=(',', ':')).encode()).hexdigest()

    def validated_subtree(self, source):
        self.validate_cancel_source(source)
        scope = self.job(source.root_id)['scope']
        return self.local_subtree(source.selected_task_id,root_id=source.root_id,scope=scope)

    def local_subtree(self, selected, *, root_id, scope):
        edges, scopes, roots = {}, {}, {}
        for row in self.db.execute('SELECT task,scope,payload FROM jobs').fetchall():
            env = json.loads(row['payload'])
            edges[row['task']], scopes[row['task']], roots[row['task']] = env['parent_task_id'], row['scope'], env['root_task_id']
        for row in self.db.execute('SELECT c.child,c.parent,b.scope,b.root FROM children c JOIN batches b USING(parent,generation)').fetchall():
            if row['child'] in edges and edges[row['child']] != row['parent']:
                raise LedgerError('inconsistent persisted parent chain')
            edges[row['child']], scopes[row['child']], roots[row['child']] = row['parent'], row['scope'], row['root']
        subjects = {selected}
        while True:
            more = {t for t,p in edges.items() if p in subjects}
            if more <= subjects:
                break
            subjects |= more
        if any(scopes.get(t) != scope or roots.get(t) != root_id for t in subjects):
            raise LedgerError('subtree crosses authenticated scope')
        return tuple(sorted(subjects))

    @contextmanager
    def prepared_cancel(self, fence):
        from .root_control import RootControlJournal
        try:
            gate = self.execution_gate
            if self.db.in_transaction:
                raise OSError('prepare must precede local transaction')
            RootControlJournal.verify_prepared(gate.runtime.root_control.directory, fence)
        except (AttributeError, OSError, ValueError, TypeError) as exc:
            raise LedgerError('durably prepared original intent required') from exc
        prior = getattr(self._cancel_depth, 'fence', None)
        self._cancel_depth.fence = fence
        try:
            yield
        finally:
            self._cancel_depth.fence = prior

    def cancellation_digest(self, event_key):
        from hashlib import sha256
        row = self.db.execute('SELECT * FROM human_task_cancellations WHERE event_key=?', (event_key,)).fetchone()
        if not row:
            raise LedgerError('missing committed cancellation')
        return sha256(json.dumps(dict(row), sort_keys=True, separators=(',', ':')).encode()).hexdigest()

    def record_child_control(self, child, *, event_key, kind, reason):
        if (kind, reason) not in {('cancelled', 'cancelled_by_owner'), ('timed_out', 'business_deadline')}:
            raise LedgerError('explicit host lifecycle required')
        with self.transaction():
            row = self.db.execute('SELECT * FROM children WHERE child=?', (child,)).fetchone()
            if not row or row['terminal']:
                return False
            changed = self.db.execute('INSERT OR IGNORE INTO local_child_outcomes VALUES (?,?,?,?,?,?)',
                (child, row['parent'], row['generation'], event_key, kind, reason)).rowcount
            self._maybe_ready(row['parent'], row['generation'])
            return bool(changed)

    def mirror_task_stop(self, task, *, event_key, reason, kind="cancelled"):
        if (kind,reason) not in {('cancelled','cancelled_by_owner'),('timed_out','business_deadline')}:
            raise LedgerError('explicit stop lifecycle required')
        from .approval_state import ApprovalStore
        root_id = self.local_root_for(task)
        row = self.db.execute('SELECT attempt,state FROM executions WHERE task=?', (task,)).fetchone()
        pending = bool(row and row['state'] in {'starting','bound','unknown'})
        if row and row['state'] != 'completed':
            pending |= self.db.execute('SELECT 1 FROM approval_processes WHERE task=? AND attempt=?', (task,row['attempt'])).fetchone() is not None
        root = self.root(task)
        pending |= bool(root and root['state'] in {'sending','unknown'})
        sends = self.db.execute("SELECT state FROM sends WHERE json_extract(envelope,'$.task_id')=?", (task,)).fetchall()
        pending |= any(r['state'] in {'sending','unknown'} for r in sends)
        if self.db.execute('SELECT 1 FROM children WHERE child=? AND terminal IS NULL', (task,)).fetchone():
            pending |= any(r['state']=='sent' for r in sends)
        generation = self.db.execute('SELECT max(generation) FROM peer_waits WHERE task=?', (task,)).fetchone()[0] or 0
        gate = getattr(self,'execution_gate',None)
        if gate:
            with gate.runtime._permit_lock:
                permit = gate.runtime._permits.get(task)
                if permit: generation = permit.generation
        self.db.execute('INSERT OR IGNORE INTO local_task_stops VALUES (?,?,?,?,?,?,?,?,?)',
            (task, root_id, event_key, kind, reason, 'stop_pending' if pending else 'not_started',
             row['attempt'] if row else None, generation, 'stop_requested' if pending else 'not_started'))
        ApprovalStore(self).stop_task(task, reason=reason)
        self.db.execute("UPDATE jobs SET state=? WHERE task=? AND state IN ('pending','waiting','waiting_user','waiting_agent','blocked','completed','report_queued')", (kind,task))
        self.db.execute("UPDATE executions SET state=? WHERE task=? AND state IN ('waiting','blocked')", (kind,task))
        self.db.execute("UPDATE roots SET state=? WHERE task=? AND state='pending'", (kind,task))
        self.db.execute("UPDATE sends SET state='cancelled' WHERE json_extract(envelope,'$.task_id')=? AND state IN ('pending','queued')", (task,))
        self.db.execute("UPDATE dispatch_enrollments SET state='revoked',evidence_code='parent_stopped' WHERE local_child_id=?",(task,))
        self.db.execute("UPDATE batches SET state='cancelled' WHERE parent=? AND state IN ('collecting','sealed','ready')", (task,))
        self.db.execute("UPDATE wakes SET state='cancelled' WHERE parent=? AND state IN ('queued','refused')", (task,))
        self.db.execute("DELETE FROM capabilities WHERE json_extract(context,'$.task')=?", (task,))
        self.record_child_control(task, event_key=event_key, kind=kind, reason=reason)

    def cancel_subtree(self, source, *, now):
        fence = getattr(self._cancel_depth, 'fence', None)
        if not fence or fence.event_key != source.event_key or fence.source_selected_local_task_id != source.selected_task_id:
            raise LedgerError('durably prepared root fence required')
        with self.transaction():
            tasks = self.validated_subtree(source)
            if tasks != fence.source_local_subject_task_ids:
                raise LedgerError('prepared subtree changed')
            self.db.execute('INSERT OR IGNORE INTO human_task_cancellations VALUES (?,?,?,?,?,?,?,?,?)',
                (source.event_key, source.app_id, source.chat_id, source.actor, source.source_message_id,
                 source.root_id, source.selected_task_id, 'cancelled_by_owner', now))
            stopped = []
            for task in tasks:
                if self.task_cancellable(task) or self.task_stop(task):
                    self.mirror_task_stop(task, event_key=source.event_key, reason='cancelled_by_owner')
                    stopped.append(task)
            return tuple(stopped)

    def ensure_root_open(self, scope, root):
        with self._lock:
            if self.is_task_stopped(root):
                raise LedgerError('task cancelled by owner')
            if self.db.execute('SELECT 1 FROM root_aborts WHERE scope=? AND root=?', (scope, root)).fetchone():
                raise LedgerError('root was explicitly terminated by the operator')

    def add_root(self, scope, message, envelope, requester):
        with self.transaction():
            created = self.intake_dispatch(scope, message, envelope)
            old = self.db.execute("SELECT requester FROM roots WHERE task=?", (envelope.task_id,)).fetchone()
            if old and old["requester"] != requester:
                raise LedgerError("immutable root requester mismatch")
            self.db.execute("INSERT OR IGNORE INTO roots(task,requester) VALUES (?,?)", (envelope.task_id, requester))
            if created and requester and not message.startswith('local:'):
                self._feedback('register_human', message, requester)
            return created

    def root(self, task):
        with self._lock:
            row = self.db.execute("SELECT * FROM roots WHERE task=?", (task,)).fetchone()
            return dict(row) if row else None

    def set_root_channel(
        self,
        task,
        *,
        chat_id,
        chat_type="group",
        source_message_id=None,
        parent_message_id=None,
        thread_key=None,
        reset_session=False,
        parent_session_task=None,
        parent_engine_session=None,
    ):
        with self.transaction():
            self.db.execute(
                """INSERT OR IGNORE INTO root_channels(
                    task, chat_id, chat_type, source_message_id, parent_message_id,
                    thread_key, reset_session, parent_session_task, parent_engine_session, engine_session
                ) VALUES (?,?,?,?,?,?,?,?,?,NULL)""",
                (
                    task,
                    chat_id,
                    chat_type,
                    source_message_id,
                    parent_message_id,
                    thread_key,
                    1 if reset_session else 0,
                    parent_session_task,
                    parent_engine_session,
                ),
            )

    def root_channel(self, task):
        with self._lock:
            row = self.db.execute("SELECT * FROM root_channels WHERE task=?", (task,)).fetchone()
            return dict(row) if row else None

    def record_root_engine_session(self, task, engine_session, *, session_task=None, updated_at=None):
        if not isinstance(engine_session, str) or not engine_session:
            return
        import time as _time
        now = float(_time.time() if updated_at is None else updated_at)
        with self.transaction():
            row = self.db.execute("SELECT * FROM root_channels WHERE task=?", (task,)).fetchone()
            if row is None:
                return
            owner_task = session_task or row["parent_session_task"] or task
            self.db.execute(
                "UPDATE root_channels SET parent_session_task=?, engine_session=? WHERE task=?",
                (owner_task, engine_session, task),
            )
            if row["thread_key"]:
                self.db.execute(
                    """INSERT INTO conversation_sessions(thread_key, session_task, engine_session, updated_at)
                       VALUES (?,?,?,?)
                       ON CONFLICT(thread_key) DO UPDATE SET
                           session_task=excluded.session_task,
                           engine_session=excluded.engine_session,
                           updated_at=excluded.updated_at""",
                    (row["thread_key"], owner_task, engine_session, now),
                )

    def conversation_session(self, thread_key):
        if not thread_key:
            return None
        with self._lock:
            row = self.db.execute(
                "SELECT thread_key, session_task, engine_session, updated_at FROM conversation_sessions WHERE thread_key=?",
                (thread_key,),
            ).fetchone()
            return dict(row) if row else None

    def clear_conversation_session(self, thread_key):
        if not thread_key:
            return
        with self.transaction():
            self.db.execute("DELETE FROM conversation_sessions WHERE thread_key=?", (thread_key,))

    def get_conversation_cwd(self, thread_key):
        if not thread_key:
            return None
        with self._lock:
            row = self.db.execute(
                "SELECT cwd FROM conversation_prefs WHERE thread_key=?", (thread_key,)
            ).fetchone()
            return row["cwd"] if row and row["cwd"] else None

    def set_conversation_cwd(self, thread_key, cwd):
        if not thread_key:
            return
        import time as _time
        with self.transaction():
            if cwd is None:
                self.db.execute("DELETE FROM conversation_prefs WHERE thread_key=?", (thread_key,))
            else:
                self.db.execute(
                    """INSERT INTO conversation_prefs(thread_key, cwd, updated_at)
                       VALUES (?,?,?)
                       ON CONFLICT(thread_key) DO UPDATE SET cwd=excluded.cwd, updated_at=excluded.updated_at""",
                    (thread_key, str(cwd), float(_time.time())),
                )

    def pending_approval_count(self, app_id=None):
        return len(self.pending_approvals(app_id=app_id))

    def legacy_pending_approval_previews(self, *, app_id, chat_id, actor):
        """Exact original card scope only; legacy previews grant no task ownership."""
        with self._lock:
            if not self.db.execute("SELECT 1 FROM sqlite_master WHERE name='approval_cards'").fetchone():
                return []
            return [dict(row) for row in self.db.execute("""SELECT c.operation_key,c.title,c.disclosure
                FROM approval_cards c LEFT JOIN approval_intents i USING(operation_key)
                WHERE c.state='pending' AND c.app_id=? AND c.chat_id=? AND c.expected_user=?
                  AND (i.operation_key IS NULL OR (i.provenance='legacy_unverified' AND i.task_id IS NULL AND i.root_id IS NULL))
                ORDER BY c.rowid""",(app_id,chat_id,actor)).fetchall()]

    def pending_approvals(self, app_id=None, expected_user=None):
        with self._lock:
            exists = self.db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='approval_cards'"
            ).fetchone()
            if not exists:
                return []
            clauses = ["state='pending'"]
            params = []
            if app_id:
                clauses.append("app_id=?")
                params.append(app_id)
            if expected_user:
                clauses.append("expected_user=?")
                params.append(expected_user)
            sql = f"SELECT * FROM approval_cards WHERE {' AND '.join(clauses)} ORDER BY rowid"
            return [dict(r) for r in self.db.execute(sql, params).fetchall()]

    def get_conversation_model_prefs(self, thread_key):
        if not thread_key:
            return None
        with self._lock:
            row = self.db.execute(
                "SELECT model, reasoning_effort FROM conversation_model_prefs WHERE thread_key=?",
                (thread_key,),
            ).fetchone()
            return dict(row) if row else None

    def set_conversation_model_prefs(self, thread_key, *, model=None, reasoning_effort=None, clear=False):
        if not thread_key:
            return
        import time as _time
        with self.transaction():
            if clear:
                self.db.execute("DELETE FROM conversation_model_prefs WHERE thread_key=?", (thread_key,))
                return
            old = self.db.execute(
                "SELECT model, reasoning_effort FROM conversation_model_prefs WHERE thread_key=?",
                (thread_key,),
            ).fetchone()
            new_model = model if model is not None else (old["model"] if old else None)
            new_effort = reasoning_effort if reasoning_effort is not None else (old["reasoning_effort"] if old else None)
            self.db.execute(
                """INSERT INTO conversation_model_prefs(thread_key, model, reasoning_effort, updated_at)
                   VALUES (?,?,?,?)
                   ON CONFLICT(thread_key) DO UPDATE SET
                       model=excluded.model,
                       reasoning_effort=excluded.reasoning_effort,
                       updated_at=excluded.updated_at""",
                (thread_key, new_model, new_effort, float(_time.time())),
            )

    def find_session_by_message(self, message_id):
        if not isinstance(message_id, str) or not message_id:
            return None
        with self._lock:
            row = self.db.execute(
                """SELECT rc.task, rc.parent_session_task, rc.engine_session, rc.thread_key
                   FROM root_channels rc
                   JOIN roots r ON r.task = rc.task
                   WHERE (r.message = ? OR rc.source_message_id = ?)
                     AND rc.engine_session IS NOT NULL
                   ORDER BY rc.rowid DESC LIMIT 1""",
                (message_id, message_id),
            ).fetchone()
            if row is None:
                return None
            return {
                "session_task": row["parent_session_task"] or row["task"],
                "engine_session": row["engine_session"],
                "thread_key": row["thread_key"],
            }

    def complete_root(self, task, request):
        with self.transaction():
            if self.is_task_stopped(task):
                raise LedgerError('cancelled output cannot be published')
            if self.execution(task)["state"] != "completed":
                raise LedgerError("root output is not complete")
            row = self.root(task)
            if row is None:
                raise LedgerError("missing root target")
            serialized = json.dumps(asdict(request), sort_keys=True, ensure_ascii=False) if request else None
            if row["request"] and row["request"] != serialized:
                raise LedgerError("root output already queued")
            self.db.execute("UPDATE roots SET request=?,state=? WHERE task=? AND state='pending'",
                            (serialized, "pending" if request else "local", task))
            self.db.execute("UPDATE jobs SET state='completed' WHERE task=?", (task,))

    def claim_root_send(self):
        with self.transaction():
            row = next((candidate for candidate in self.db.execute(
                "SELECT * FROM roots WHERE state='pending' AND request IS NOT NULL ORDER BY rowid").fetchall()
                if not self.is_task_stopped(candidate['task']) and self.ensure_peer_attribution(candidate['task'])), None)
            if row is None:
                return None
            self.db.execute("UPDATE roots SET state='sending' WHERE task=?", (row["task"],))
            return {"task": row["task"], "request": Outgoing(**json.loads(row["request"]))}

    def finish_root_send(self, task, message):
        with self.transaction():
            if not message or self.db.execute("UPDATE roots SET state='sent',message=? WHERE task=? AND state='sending'", (message, task)).rowcount != 1:
                raise LedgerError("invalid root send completion")
            self._feedback_stage(task, 'delivered', 'root-send')

    def unknown_root_send(self, task):
        with self.transaction():
            changed = self.db.execute("UPDATE roots SET state='unknown' WHERE task=? AND state='sending'", (task,)).rowcount
            if changed:
                self._feedback_block(task, 'delivery_unknown', 'root-send')

    def reserve_capability(self, digest):
        with self.transaction():
            self.db.execute("INSERT INTO capabilities VALUES (?,NULL)", (digest,))

    def bind_capability(self, digest, context):
        with self.transaction():
            row = self.db.execute("SELECT context FROM capabilities WHERE digest=?", (digest,)).fetchone()
            value = json.dumps(asdict(context), sort_keys=True)
            if row is None or (row["context"] is not None and row["context"] != value):
                raise LedgerError("invalid or conflicting capability binding")
            self.db.execute("UPDATE capabilities SET context=? WHERE digest=?", (value, digest))

    def capability(self, digest):
        with self._lock:
            row = self.db.execute("SELECT context FROM capabilities WHERE digest=?", (digest,)).fetchone()
            if row is None or row["context"] is None:
                raise LedgerError("capability is not bound")
            return json.loads(row["context"])

    def revoke_capability(self, digest):
        with self.transaction():
            self.db.execute("DELETE FROM capabilities WHERE digest=?", (digest,))

    @staticmethod
    def _parse_chat_ids(raw) -> list[str]:
        try:
            vals = json.loads(raw or "[]")
            if isinstance(vals, list):
                return [str(v) for v in vals if isinstance(v, str) and v]
        except ValueError:
            pass
        return []

    def seed_team_bindings(
        self,
        bindings,
        *,
        self_agent: str,
        default_chat_id: str,
        self_display_name: str | None = None,
        binding_names: dict[str, str] | None = None,
    ):
        """Seed static runtime.toml bindings into durable team_bindings without undoing explicit unbinds."""
        import time as _time

        now = float(_time.time())
        names_map = dict(binding_names or {})
        if self_display_name and self_display_name.strip():
            names_map[self_agent] = self_display_name.strip()
        with self.transaction():
            for alias, open_id in bindings.items():
                configured_disp = (names_map.get(alias) or "").strip() or alias
                row = self.db.execute(
                    "SELECT * FROM team_bindings WHERE alias=?", (alias,)
                ).fetchone()
                if row is None:
                    self.db.execute(
                        """INSERT INTO team_bindings(alias, open_id, display_name, source, chat_ids, active, updated_at)
                           VALUES (?,?,?,?,?,1,?)""",
                        (alias, open_id, configured_disp, "config", json.dumps([default_chat_id]), now),
                    )
                elif alias == self_agent:
                    chats = self._parse_chat_ids(row["chat_ids"])
                    if default_chat_id and default_chat_id not in chats:
                        chats.append(default_chat_id)
                    new_disp = configured_disp if alias in names_map else row["display_name"]
                    self.db.execute(
                        "UPDATE team_bindings SET open_id=?, display_name=?, chat_ids=?, active=1, updated_at=? WHERE alias=?",
                        (open_id, new_disp, json.dumps(chats), now, alias),
                    )
                elif row["active"] == 1 and row["open_id"] == open_id:
                    chats = self._parse_chat_ids(row["chat_ids"])
                    changed = False
                    if default_chat_id and default_chat_id not in chats:
                        chats.append(default_chat_id)
                        changed = True
                    new_disp = row["display_name"]
                    if alias in names_map and (row["display_name"] == alias or row["source"] == "config"):
                        if new_disp != configured_disp:
                            new_disp = configured_disp
                            changed = True
                    if changed:
                        self.db.execute(
                            "UPDATE team_bindings SET display_name=?, chat_ids=?, updated_at=? WHERE alias=?",
                            (new_disp, json.dumps(chats), now, alias),
                        )

    def list_team_bindings(self, *, active_only: bool = True) -> list[dict]:
        with self._lock:
            sql = "SELECT * FROM team_bindings"
            if active_only:
                sql += " WHERE active=1"
            sql += " ORDER BY alias"
            rows = []
            for row in self.db.execute(sql).fetchall():
                item = dict(row)
                item["chat_ids"] = self._parse_chat_ids(item.get("chat_ids"))
                rows.append(item)
            return rows

    def active_bindings_map(self) -> dict[str, str]:
        return {row["alias"]: row["open_id"] for row in self.list_team_bindings(active_only=True)}

    def is_agent_in_chat(self, alias: str, chat_id: str) -> bool:
        with self._lock:
            total = self.db.execute("SELECT COUNT(1) AS n FROM team_bindings").fetchone()["n"]
            if total == 0:
                return True
            row = self.db.execute(
                "SELECT chat_ids FROM team_bindings WHERE alias=? AND active=1", (alias,)
            ).fetchone()
            if row is None:
                return False
            chats = self._parse_chat_ids(row["chat_ids"])
            return (not chats) or (chat_id in chats)

    def bind_team_member(
        self,
        alias: str,
        open_id: str,
        *,
        display_name: str | None = None,
        chat_id: str | None = None,
        source: str = "dynamic",
    ) -> dict:
        import re as _re
        import time as _time

        clean_alias = _re.sub(r"\s+", "-", (alias or "").strip())
        if (
            not clean_alias
            or len(clean_alias) > 48
            or any(ord(ch) < 32 for ch in clean_alias)
            or not _re.fullmatch(r"[\w.-]+", clean_alias)
        ):
            raise LedgerError("无效的成员名称（支持中英文、数字、下划线、点号和短横线，最长 48 字符）")
        if not isinstance(open_id, str) or not open_id.strip() or open_id == "all":
            raise LedgerError("无效的目标 open_id")
        clean_oid = open_id.strip()
        clean_name = (display_name or "").strip() or clean_alias
        now = float(_time.time())
        with self.transaction():
            conflict = self.db.execute(
                "SELECT alias, display_name FROM team_bindings WHERE open_id=? AND active=1 AND LOWER(alias)<>LOWER(?)",
                (clean_oid, clean_alias),
            ).fetchone()
            if conflict is not None:
                raise LedgerError(f"该 Bot 已以名称 `{conflict['display_name']}` 绑定")
            existing = self.db.execute(
                "SELECT * FROM team_bindings WHERE LOWER(alias)=LOWER(?)", (clean_alias,)
            ).fetchone()
            if existing is not None and existing["active"] == 1 and existing["open_id"] != clean_oid:
                raise LedgerError(f"名称 `{existing['alias']}` 已被其他成员占用，请指定新名称")
            target_alias = existing["alias"] if (existing is not None and existing["active"] == 1) else clean_alias
            if existing is not None and existing["alias"] != target_alias:
                self.db.execute("DELETE FROM team_bindings WHERE alias=?", (existing["alias"],))
            chats = self._parse_chat_ids(existing["chat_ids"]) if existing else []
            disc = self.db.execute(
                "SELECT display_name, chat_ids FROM discovered_bots WHERE open_id=?", (clean_oid,)
            ).fetchone()
            if disc is not None:
                for cid in self._parse_chat_ids(disc["chat_ids"]):
                    if cid not in chats:
                        chats.append(cid)
                if not display_name and disc["display_name"]:
                    clean_name = disc["display_name"]
            if chat_id and chat_id not in chats:
                chats.append(chat_id)
            self.db.execute(
                """INSERT INTO team_bindings(alias, open_id, display_name, source, chat_ids, active, updated_at)
                   VALUES (?,?,?,?,?,1,?)
                   ON CONFLICT(alias) DO UPDATE SET
                       open_id=excluded.open_id,
                       display_name=excluded.display_name,
                       source=excluded.source,
                       chat_ids=excluded.chat_ids,
                       active=1,
                       updated_at=excluded.updated_at""",
                (target_alias, clean_oid, clean_name, source, json.dumps(chats), now),
            )
            row = dict(self.db.execute("SELECT * FROM team_bindings WHERE alias=?", (target_alias,)).fetchone())
            row["chat_ids"] = self._parse_chat_ids(row.get("chat_ids"))
            return row

    def unbind_team_member(self, alias: str, *, self_agent: str) -> bool:
        import time as _time

        query = (alias or "").strip()
        if not query:
            return False
        with self.transaction():
            row = self.db.execute(
                "SELECT alias, display_name FROM team_bindings WHERE active=1 AND (LOWER(alias)=LOWER(?) OR LOWER(display_name)=LOWER(?)) LIMIT 1",
                (query, query),
            ).fetchone()
            if row is None:
                if query.lower() == self_agent.lower():
                    raise LedgerError("不能解绑当前节点自身")
                return False
            if row["alias"] == self_agent:
                raise LedgerError("不能解绑当前节点自身")
            cur = self.db.execute(
                "UPDATE team_bindings SET active=0, updated_at=? WHERE alias=? AND active=1",
                (float(_time.time()), row["alias"]),
            )
            return cur.rowcount == 1

    def record_discovered_bot(
        self,
        open_id: str,
        *,
        display_name: str | None = None,
        chat_id: str,
        self_open_id: str | None = None,
    ) -> bool:
        import time as _time

        if not isinstance(open_id, str) or not open_id.strip() or open_id == "all":
            return False
        clean_oid = open_id.strip()
        if self_open_id and clean_oid == self_open_id:
            return False
        if not isinstance(chat_id, str) or not chat_id.strip():
            return False
        clean_cid = chat_id.strip()
        fallback_name = f"bot-{clean_oid[-6:]}"
        provided_name = (display_name or "").strip()
        now = float(_time.time())
        with self.transaction():
            row = self.db.execute(
                "SELECT * FROM discovered_bots WHERE open_id=?", (clean_oid,)
            ).fetchone()
            chats = self._parse_chat_ids(row["chat_ids"]) if row else []
            if clean_cid not in chats:
                chats.append(clean_cid)
            final_name = provided_name or (row["display_name"] if row else fallback_name)
            self.db.execute(
                """INSERT INTO discovered_bots(open_id, display_name, last_chat_id, chat_ids, last_seen_at)
                   VALUES (?,?,?,?,?)
                   ON CONFLICT(open_id) DO UPDATE SET
                       display_name=excluded.display_name,
                       last_chat_id=excluded.last_chat_id,
                       chat_ids=excluded.chat_ids,
                       last_seen_at=excluded.last_seen_at""",
                (clean_oid, final_name, clean_cid, json.dumps(chats), now),
            )
            # Also enrich chat presence for an already-bound member automatically.
            bound = self.db.execute(
                "SELECT alias, display_name, chat_ids FROM team_bindings WHERE open_id=? AND active=1",
                (clean_oid,),
            ).fetchone()
            if bound is not None:
                b_chats = self._parse_chat_ids(bound["chat_ids"])
                changed = False
                if clean_cid not in b_chats:
                    b_chats.append(clean_cid)
                    changed = True
                new_b_name = bound["display_name"]
                if provided_name and bound["display_name"] == bound["alias"]:
                    new_b_name = provided_name
                    changed = True
                if changed:
                    self.db.execute(
                        "UPDATE team_bindings SET display_name=?, chat_ids=?, updated_at=? WHERE alias=?",
                        (new_b_name, json.dumps(b_chats), now, bound["alias"]),
                    )
            return True

    def list_discovered_bots(self, *, exclude_bound: bool = True) -> list[dict]:
        with self._lock:
            bound_oids = set()
            if exclude_bound:
                bound_oids = {
                    r["open_id"]
                    for r in self.db.execute("SELECT open_id FROM team_bindings WHERE active=1").fetchall()
                }
            rows = []
            for row in self.db.execute(
                "SELECT * FROM discovered_bots ORDER BY last_seen_at DESC"
            ).fetchall():
                if exclude_bound and row["open_id"] in bound_oids:
                    continue
                item = dict(row)
                item["chat_ids"] = self._parse_chat_ids(item.get("chat_ids"))
                rows.append(item)
            return rows

    def seed_authorized_chat(self, chat_id: str, *, label: str = "主协作群"):
        import time as _time

        if not isinstance(chat_id, str) or not chat_id.strip():
            return
        now = float(_time.time())
        with self.transaction():
            self.db.execute(
                """INSERT INTO authorized_chats(chat_id, label, enabled, updated_at)
                   VALUES (?,?,1,?)
                   ON CONFLICT(chat_id) DO UPDATE SET enabled=1, updated_at=excluded.updated_at""",
                (chat_id.strip(), label, now),
            )

    def enable_authorized_chat(self, chat_id: str, *, label: str = "") -> dict:
        import time as _time

        clean = (chat_id or "").strip()
        if not clean:
            raise LedgerError("无效的群 chat_id")
        now = float(_time.time())
        with self.transaction():
            self.db.execute(
                """INSERT INTO authorized_chats(chat_id, label, enabled, updated_at)
                   VALUES (?,?,1,?)
                   ON CONFLICT(chat_id) DO UPDATE SET
                       label=CASE WHEN excluded.label <> '' THEN excluded.label ELSE authorized_chats.label END,
                       enabled=1,
                       updated_at=excluded.updated_at""",
                (clean, (label or "").strip(), now),
            )
            return dict(self.db.execute("SELECT * FROM authorized_chats WHERE chat_id=?", (clean,)).fetchone())

    def disable_authorized_chat(self, chat_id: str, *, primary_chat_id: str) -> bool:
        import time as _time

        clean = (chat_id or "").strip()
        if not clean:
            return False
        if clean == primary_chat_id:
            raise LedgerError("主协作群不可停用")
        with self.transaction():
            cur = self.db.execute(
                "UPDATE authorized_chats SET enabled=0, updated_at=? WHERE chat_id=? AND enabled=1",
                (float(_time.time()), clean),
            )
            return cur.rowcount == 1

    def is_chat_authorized(self, chat_id: str, *, primary_chat_id: str | None = None) -> bool:
        if not isinstance(chat_id, str) or not chat_id:
            return False
        if primary_chat_id and chat_id == primary_chat_id:
            return True
        with self._lock:
            row = self.db.execute(
                "SELECT enabled FROM authorized_chats WHERE chat_id=?", (chat_id,)
            ).fetchone()
            return bool(row and row["enabled"] == 1)

    def find_waiting_child_for_worker(self, scope: str, worker: str, *, reply_to_message_id: str | None = None) -> dict | None:
        """Find the open (terminal IS NULL) child task dispatched to `worker` in `scope`.

        Prefers an exact match on `sends.message == reply_to_message_id` when the peer quote-replied,
        falling back to the oldest waiting child for that worker in `scope`.
        """
        with self._lock:
            rows = self.db.execute(
                """SELECT c.child, c.parent, c.generation, c.worker, b.root, b.requester, b.scope, s.message AS sent_message_id
                   FROM children c
                   JOIN batches b ON b.parent = c.parent AND b.generation = c.generation
                   LEFT JOIN sends s ON s.envelope LIKE '%"task_id": "' || c.child || '"%'
                   WHERE b.scope = ?
                     AND b.state IN ('collecting', 'sealed')
                     AND c.worker = ?
                     AND c.terminal IS NULL
                   ORDER BY c.rowid DESC""",
                (scope, worker),
            ).fetchall()
            if not rows:
                return None
            if reply_to_message_id:
                for r in rows:
                    if r["sent_message_id"] == reply_to_message_id:
                        return dict(r)
            return dict(rows[0])

    def list_authorized_chats(self) -> list[dict]:
        with self._lock:
            return [
                dict(r)
                for r in self.db.execute(
                    "SELECT * FROM authorized_chats WHERE enabled=1 ORDER BY rowid"
                ).fetchall()
            ]

    def set_task_threaded(self, task: str, in_thread: bool = True) -> None:
        if not task:
            return
        with self.transaction():
            self.db.execute(
                "CREATE TABLE IF NOT EXISTS task_thread_modes (task TEXT PRIMARY KEY, in_thread INTEGER NOT NULL)"
            )
            self.db.execute(
                "INSERT OR REPLACE INTO task_thread_modes(task, in_thread) VALUES (?, ?)",
                (task, 1 if in_thread else 0),
            )

    def is_task_threaded(self, task: str | None) -> bool:
        if not task:
            return False
        with self._lock:
            tbl = self.db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_thread_modes'"
            ).fetchone()
            if not tbl:
                return False
            row = self.db.execute(
                "SELECT in_thread FROM task_thread_modes WHERE task=?",
                (task,),
            ).fetchone()
            return bool(row and row["in_thread"] == 1)
