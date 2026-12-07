"""Per-application persistent runtime with exclusive execution ownership."""
from concurrent.futures import Future
from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import json
import logging
import os
from pathlib import Path
import re
from threading import RLock, Thread, current_thread
import time
from uuid import NAMESPACE_URL, uuid4, uuid5

from .commands import (
    VALID_EFFORTS,
    format_agents_report,
    format_help_menu,
    format_model_list_text,
    format_new_session_menu,
    format_pending_approvals,
    format_status_report,
)
from .coordinator import Coordinator
from .feishu_format import build_human_reply_post
from .execution_wait import PeerWait
from .ledger import Ledger, LedgerError
from .lifecycle_messages import format_peer_final
from .protocol import Envelope
from .roster import Endpoint
from .task_tools import TaskContext, TaskTools
from .transport import Outgoing

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class EngineOutput:
    final_response: str
    history: list
    peer_wait: PeerWait | None = None


class Runtime:
    def __init__(
        self,
        endpoint,
        state,
        engine,
        sender,
        *,
        feedback_transport=None,
        bot_name=None,
        binding_names=None,
        natural_collab=False,
        quiet_protocol=False,
        shared_ledger=None,
    ):
        self.endpoint, self.engine, self.sender = endpoint, engine, sender
        self._bot_name_override = bot_name.strip() if isinstance(bot_name, str) and bot_name.strip() else None
        self.state = Path(state)
        self.state.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(self.state, 0o700)
        self.media_dir = self.state / "media"
        if getattr(self.engine, "media_dir", None) is None:
            try:
                setattr(self.engine, "media_dir", self.media_dir)
            except Exception:
                pass
        self._lease = (self.state / "owner.lock").open("a+")
        try:
            fcntl.flock(self._lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self._lease.close()
            raise RuntimeError("state directory already owned by another runtime") from None
        self.owner_instance = uuid4().hex
        try:
            self.ledger = Ledger(self.state / "ledger.sqlite3")
            self.ledger.bind_runtime(endpoint.scope)
            self.feedback_pump = None
            if feedback_transport is not None:
                from .feedback import FeedbackStore, FeedbackPump
                store = FeedbackStore(self.ledger, endpoint)
                store.recover()
                self.feedback_pump = FeedbackPump(store, feedback_transport)
            self.ledger.recover_interrupted()
            for job in self.ledger.jobs():
                self.ledger.ensure_peer_attribution(job['task'])
            self.binding_names = dict(binding_names or {})
            self.ledger.seed_authorized_chat(endpoint.chat_id)
            self.ledger.seed_team_bindings(
                endpoint.bindings,
                self_agent=endpoint.agent,
                default_chat_id=endpoint.chat_id,
                self_display_name=self._bot_display_name(),
                binding_names=binding_names,
            )
            self._owns_shared_ledger = False
            if shared_ledger is not None:
                self.shared_ledger = shared_ledger
            elif natural_collab:
                from .shared_ledger import SharedTaskLedger
                self.shared_ledger = SharedTaskLedger(self.state / "shared_tasks.sqlite3")
                self._owns_shared_ledger = True
            else:
                self.shared_ledger = None
            self.coordinator = Coordinator(
                endpoint,
                self.ledger,
                natural_collab=natural_collab,
                quiet_protocol=quiet_protocol,
                bot_name=self._bot_display_name(),
                shared_ledger=self.shared_ledger,
            )
            self._peer_short_tags: dict[str, str] = {}
            self._peer_shared_task_ids: dict[str, str] = {}
            self.tools = TaskTools(self.coordinator)
            self.engine.tools = self.tools
            self.engine.session_started = self._record_engine_session
            from .run_permits import RunPermitBroker
            self.run_permits = RunPermitBroker()
            self._permits = {}
            self._permit_lock = RLock()
            self._residents = {}
            self._futures = {}
            self._active_threads = {}
            self._inflight_command_msgs = set()
            self._tick_lock = RLock()
            self._closed = False
            self._quiescing = False
            from .root_control import RootControlJournal
            from .execution_gate import ExecutionGate
            from .task_control import TaskControl
            self.root_control = RootControlJournal(self)
            self.execution_gate = ExecutionGate(self)
            self.ledger.execution_gate = self.execution_gate
            self.coordinator.execution_gate = self.execution_gate
            self.task_control = TaskControl(self)
            from .target_queue import TargetQueue
            self.target_queue = TargetQueue(self) if natural_collab and self.shared_ledger is not None else None
            self.coordinator.target_queue = self.target_queue
            from .approval_recovery import ApprovalRecovery
            self.approval_recovery = ApprovalRecovery(self)
            self.engine.approval_recovery = self.approval_recovery
            self.rpc = None
            self.model_catalog = None
            self.model_picker_sender = None
            self.team_card_sender = None
            self.roundtable_card_sender = None
            self.group_history_scanner = None
            self._dynamic_app_bindings: dict[str, str] = {}
            self.refresh_endpoint_bindings()
            self.sync_shared_roster()
            self.task_control.reconcile_source_fences()
            self.task_control.apply_local_deadlines()
            self.task_control.recover_stop_deliveries()
            self.task_control.apply_shared_stops()
            if self.target_queue is not None:
                self.target_queue.reconcile_enrollments()
        except BaseException:
            if getattr(self, 'feedback_pump', None) is not None:
                self.feedback_pump.close()
            if hasattr(self, 'ledger'):
                self.ledger.db.close()
            self._lease.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def start_rpc(self):
        from .tool_rpc import ToolRPC
        if self.rpc is None:
            self.rpc = ToolRPC(self.state / "tools.sock", self.tools)
            self.engine.rpc = self.rpc
        return self.rpc

    def ingest(self, raw):
        with self._tick_lock:
            if self._closed:
                return "quarantined"
            return self.coordinator.ingest(raw)

    def _scope_for_channel(self, chat_id, chat_type):
        if chat_type == "group" and isinstance(chat_id, str) and chat_id:
            return f"{self.endpoint.app_id}:{chat_id}"
        return self.endpoint.scope

    def is_chat_authorized(self, chat_id: str) -> bool:
        return self.ledger.is_chat_authorized(chat_id, primary_chat_id=self.endpoint.chat_id)

    def enable_chat(self, chat_id: str, *, label: str = "") -> dict:
        return self.ledger.enable_authorized_chat(chat_id, label=label)

    def disable_chat(self, chat_id: str) -> bool:
        return self.ledger.disable_authorized_chat(chat_id, primary_chat_id=self.endpoint.chat_id)

    def run_local(
        self,
        prompt,
        *,
        requester=None,
        message_id=None,
        chat_id=None,
        chat_type="group",
        parent_message_id=None,
        thread_key=None,
        reset_session=False,
    ):
        # Trusted local operator/root-ingress path, never exposed as an MCP tool.
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("root prompt required")
        task_scope = self._scope_for_channel(chat_id, chat_type)
        task = str(uuid5(NAMESPACE_URL, task_scope + ":" + message_id)) if message_id else str(uuid4())
        env = Envelope("root_" + task, task, None, task, "dispatch", self.endpoint.agent,
                       self.endpoint.agent, self.endpoint.agent, prompt)
        with self._tick_lock:
            if self._closed:
                raise RuntimeError("runtime is closed")
            if self._quiescing:
                raise RuntimeError("runtime is closing; execution admission paused")
            created = self.ledger.add_root(task_scope, message_id or "local:" + task, env, requester)
            if created:
                parent_session_task = None
                parent_engine_session = None
                if reset_session and thread_key:
                    self.ledger.clear_conversation_session(thread_key)
                elif not reset_session and parent_message_id:
                    found = self.ledger.find_session_by_message(parent_message_id)
                    if found:
                        parent_session_task = found["session_task"]
                        parent_engine_session = found["engine_session"]
                if chat_id or chat_type != "group" or thread_key or parent_message_id or reset_session:
                    self.ledger.set_root_channel(
                        task,
                        chat_id=chat_id or self.endpoint.chat_id,
                        chat_type=chat_type,
                        source_message_id=message_id,
                        parent_message_id=parent_message_id,
                        thread_key=thread_key,
                        reset_session=reset_session,
                        parent_session_task=parent_session_task,
                        parent_engine_session=parent_engine_session,
                    )
        return task

    def _run_authenticated_human(self, prompt, *, source_app, source_event, **kwargs):
        """SDK router-only admission; source commit precedes any scheduler admission."""
        from .approval_state import ApprovalStore
        if source_app != self.endpoint.app_id or not isinstance(source_event, str) or not source_event:
            raise LedgerError("accepted SDK application/event required")
        with self._tick_lock:
            with self.ledger.transaction():
                task = self.run_local(prompt, **kwargs)
                if not ApprovalStore(self.ledger)._record_authenticated_human_source(task,
                        app_id=source_app, chat_id=kwargs["chat_id"], user_id=kwargs["requester"],
                        message_id=kwargs["message_id"], event_key=source_event, source_kind="human_root"):
                    raise LedgerError("authenticated human source conflicts with admitted task")
                from .task_control import TaskLink
                self.ledger.put_task_link(TaskLink(task, source_app, kwargs['chat_id'], task, task,
                    None, None, source_app, kwargs['message_id']))
                return task

    def record_human_deadline(self, task_id: str, deadline: "BusinessDeadline") -> bool:
        """Private host entry; a typed instance without accepted SDK evidence fails."""
        from .execution_gate import TaskNotExecutable
        from .task_lifecycle import BusinessDeadline
        if not isinstance(deadline, BusinessDeadline) or deadline.source_app != self.endpoint.app_id:
            return False
        with self._tick_lock:
            store=self.approval_recovery.store
            try:
                link=self.execution_gate.link_for(task_id)
            except TaskNotExecutable:
                return False
            with self.execution_gate.root_guard(link), store._task_gate(task_id):
                accepted=store.set_business_deadline(task_id,deadline)
                if accepted and self.target_queue is not None:
                    import sqlite3
                    try:
                        self.target_queue.propagate_local_deadline(task_id)
                    except sqlite3.Error:
                        # Local human provenance is already committed. The
                        # existing queue reconciliation retries only propagation.
                        logger.warning('shared deadline propagation requires reconciliation')
                return accepted

    PEER_SESSION_TTL_SECONDS = 7200.0

    def run_peer_natural(
        self,
        *,
        peer_alias: str,
        peer_open_id: str,
        prompt: str,
        message_id: str,
        chat_id: str,
        parent_message_id: str | None = None,
        multi_target_broadcast: bool = False,
    ):
        """Admit a peer request and durable linkage atomically with runtime close."""
        with self._tick_lock:
            if self._closed:
                raise RuntimeError("runtime is closed")
            if self._quiescing:
                raise RuntimeError("runtime is closing; execution admission paused")
            return self._run_peer_natural_locked(
                peer_alias=peer_alias,
                peer_open_id=peer_open_id,
                prompt=prompt,
                message_id=message_id,
                chat_id=chat_id,
                parent_message_id=parent_message_id,
                multi_target_broadcast=multi_target_broadcast,
            )

    def _run_peer_natural_locked(
        self,
        *,
        peer_alias,
        peer_open_id,
        prompt,
        message_id,
        chat_id,
        parent_message_id=None,
        multi_target_broadcast=False,
    ):
        from .shared_ledger import extract_short_task_ids

        shared_row = None
        short_tid = None
        if self.shared_ledger is not None:
            shared_row = self.shared_ledger.find_by_dispatch_message(message_id)
            if shared_row is not None and (
                shared_row['chat_id'] != chat_id or shared_row['to_bot'] != self.endpoint.app_id
                or not self.endpoint.app_bindings.get(peer_alias)
                or shared_row['from_bot'] != self.endpoint.app_bindings[peer_alias]
            ):
                shared_row = None
            if shared_row is None:
                source_app_id = self.endpoint.app_bindings.get(peer_alias)
                for cand_tid in extract_short_task_ids(prompt):
                    found = self.shared_ledger.get(cand_tid)
                    # Tags in a fresh request may mention someone else's task.
                    # Only adopt a dispatch addressed to us from this bound peer.
                    if found is not None and (
                        found["chat_id"] == chat_id
                        and found["to_bot"] == self.endpoint.app_id
                        and source_app_id is not None
                        and found["from_bot"] == source_app_id
                    ):
                        shared_row = found
                        break
            if shared_row is not None:
                if self.shared_ledger.is_cancelled_or_terminal(shared_row["task_id"]):
                    return None
                short_tid = shared_row["task_id"]
                if not self.shared_ledger.acknowledge(short_tid) or not self.shared_ledger.mark_running(short_tid):
                    return None
        if short_tid is None:
            tags = extract_short_task_ids(prompt)
            if tags:
                short_tid = tags[0]

        peer_display = peer_alias
        for row in self.ledger.list_team_bindings(active_only=True):
            if row["alias"] == peer_alias and row.get("display_name"):
                peer_display = row["display_name"]
                break
        if multi_target_broadcast:
            framed = (
                f"[协作成员 {peer_display}（{peer_alias}）在飞书群里发起的多人圆桌征求意见（本消息同时点名了多位成员）]\n"
                f"{prompt.strip()}\n\n"
                f"（请仅独立给出你自己的观点与判断，直接输出清晰、简洁的自然语言正文即可，宿主会自动引用原消息并在群里单目标 @ {peer_display} 回复；"
                f"严禁调用 collab_dispatch 派发或 @ 同批其他协作成员！）"
            )
        else:
            framed = (
                f"[协作成员 {peer_display}（{peer_alias}）在飞书群里向你发起的请求]\n"
                f"{prompt.strip()}\n\n"
                f"（请直接给出清晰、简洁的自然语言正文回答即可，宿主会自动引用原消息并在群里 @ 对方回复；"
                f"严禁反向调用 collab_dispatch 发回给 {peer_alias}。）"
            )
        return self._admit_peer_local(
            framed, peer_alias, peer_open_id, message_id, chat_id, short_tid, shared_row,
            parent_message_id=parent_message_id,
            multi_target_broadcast=multi_target_broadcast,
        )

    def _admit_peer_local(
        self,
        framed,
        peer_alias,
        peer_open_id,
        message_id,
        chat_id,
        short_tid,
        shared_row,
        *,
        parent_message_id=None,
        multi_target_broadcast=False,
    ):
        try:
            with self.ledger.transaction():
                thread_key = f"peer:{chat_id}:{peer_alias}"
                should_reset = True
                if parent_message_id:
                    found = self.ledger.find_session_by_message(parent_message_id)
                    if found:
                        found_ch = self.ledger.root_channel(found["session_task"])
                        if found_ch and found_ch.get("thread_key") == thread_key:
                            should_reset = False
                if should_reset:
                    active = self.ledger.conversation_session(thread_key)
                    if active and active.get("updated_at") is not None:
                        if (time.time() - float(active["updated_at"])) <= self.PEER_SESSION_TTL_SECONDS:
                            should_reset = False
                task = self.run_local(
                    framed,
                    requester=peer_open_id,
                    message_id=message_id,
                    chat_id=chat_id,
                    chat_type="group",
                    parent_message_id=parent_message_id,
                    thread_key=thread_key,
                    reset_session=should_reset,
                )
                self.ledger.record_peer_link(task,
                    root_id=shared_row['root_id'] if shared_row else None,
                    shared_task_id=shared_row['task_id'] if shared_row else None,
                    short_tag=short_tid, source_message_id=message_id, peer_alias=peer_alias,
                    source_app_id=self.endpoint.app_bindings.get(peer_alias), chat_id=chat_id)
                if multi_target_broadcast:
                    self.ledger.set_task_dispatch_restricted(task, "roundtable_broadcast")
                if shared_row is not None:
                    from .task_control import TaskLink
                    self.ledger.put_task_link(TaskLink(task, self.endpoint.app_id, chat_id, task,
                        shared_row['root_id'], shared_row['task_id'], shared_row['parent_task_id'],
                        shared_row['from_bot'], message_id))
        except Exception:
            if shared_row is not None and self.shared_ledger is not None:
                try:
                    self.shared_ledger.set_blocked(shared_row['task_id'], reason='local_peer_admission_persistence')
                except Exception as exc:
                    logger.warning('could not record shared local-persistence block (%s)', type(exc).__name__)
            raise
        # In-memory linkage only follows the durable local transaction commit.
        if short_tid:
            self._peer_short_tags[task] = short_tid
        if shared_row is not None:
            self._peer_shared_task_ids[task] = shared_row["task_id"]
            self.coordinator.parent_shared_tasks[task] = (shared_row["root_id"], shared_row["task_id"])
        return task

    def _bot_display_name(self):
        if getattr(self, "_bot_name_override", None):
            return self._bot_name_override
        bridge = getattr(self.engine, "approval_bridge", None)
        name = getattr(bridge, "agent_name", None)
        return name if isinstance(name, str) and name.strip() else self.endpoint.agent

    def _default_cwd(self) -> Path:
        ws = getattr(self.engine, "workspace", None)
        return Path(ws).expanduser() if ws is not None else Path.home()

    def _effective_cwd(self, thread_key: str | None) -> Path:
        override = self.ledger.get_conversation_cwd(thread_key) if thread_key else None
        return Path(override).expanduser() if override else self._default_cwd()

    def _strict_fence_enabled(self) -> bool:
        bridge = getattr(self.engine, "approval_bridge", None)
        return bool(getattr(bridge, "strict_workspace_fence", False))

    def _effective_model_info(self, thread_key: str | None) -> tuple[str, str]:
        default_model, default_effort = (
            self.engine.default_model_info()
            if hasattr(self.engine, "default_model_info")
            else ("default", "low")
        )
        if default_model == "default" and self.model_catalog is not None:
            models = self.model_catalog.list_models()
            if models:
                default_entry = next((m for m in models if m.get("is_default")), models[0])
                default_model = default_entry["id"]
        prefs = self.ledger.get_conversation_model_prefs(thread_key) if thread_key else None
        if not prefs:
            return default_model, default_effort
        return prefs.get("model") or default_model, prefs.get("reasoning_effort") or default_effort

    def _thread_is_running(self, thread_key: str | None) -> bool:
        if not thread_key:
            return False
        with self._tick_lock:
            return any(
                key == thread_key and task in self._futures and not self._futures[task].done()
                for task, key in self._active_threads.items()
            )

    def _emit_instant_reply(
        self,
        *,
        body: str,
        command_label: str,
        requester,
        message_id,
        chat_id,
        chat_type="group",
        thread_key=None,
        reset_session=False,
    ):
        task_scope = self._scope_for_channel(chat_id, chat_type)
        task = str(uuid5(NAMESPACE_URL, task_scope + ":" + message_id))
        env = Envelope("root_" + task, task, None, task, "dispatch", self.endpoint.agent,
                       self.endpoint.agent, self.endpoint.agent, command_label)
        with self._tick_lock:
            if self._closed:
                raise RuntimeError("runtime is closed")
            created = self.ledger.add_root(task_scope, message_id, env, requester)
            if created:
                if reset_session and thread_key:
                    self.ledger.clear_conversation_session(thread_key)
                self.ledger.set_root_channel(
                    task,
                    chat_id=chat_id or self.endpoint.chat_id,
                    chat_type=chat_type,
                    source_message_id=message_id,
                    thread_key=thread_key,
                    reset_session=reset_session,
                )
                attempt = uuid4().hex
                if self.ledger.claim_job(task, attempt):
                    self.ledger.record_job_started(task, attempt, "cmd-" + task)
                    with self.approval_recovery.store._task_gate(task), self.ledger.transaction():
                        self.ledger.save_job_output(task, attempt, body, [], "completed")
                        self._finish(task)
        return task

    def reset_conversation(self, thread_key, *, requester, message_id, chat_id, chat_type="group"):
        """Reset active conversation continuity for a thread and send the compact starter guide."""
        task_scope = self._scope_for_channel(chat_id, chat_type)
        if message_id and self.ledger.has_message_receipt(task_scope, message_id):
            logger.info("Ignoring duplicate Feishu retry for /new message_id=%s", message_id)
            return str(uuid5(NAMESPACE_URL, task_scope + ":" + message_id))
        body = format_new_session_menu(
            bot_name=self._bot_display_name(),
            cwd=self._effective_cwd(thread_key),
            strict_fence=self._strict_fence_enabled(),
        )
        return self._emit_instant_reply(
            body=body,
            command_label="/new",
            requester=requester,
            message_id=message_id,
            chat_id=chat_id,
            chat_type=chat_type,
            thread_key=thread_key,
            reset_session=True,
        )

    def _infer_engine_kind(self) -> str:
        name = type(self.engine).__name__.lower()
        if "claude" in name:
            return "claude"
        if "agy" in name:
            return "agy"
        if "codex" in name:
            return "codex"
        return "agent"

    def sync_shared_roster(self, *, extra_chat_id: str | None = None) -> None:
        """Publish this bot's global app_id + display_name + three-lock sanitized profile (never open_id or secrets)."""
        if self.shared_ledger is None:
            return
        try:
            chats = [c["chat_id"] for c in self.ledger.list_authorized_chats() if c.get("chat_id")]
            if self.endpoint.chat_id and self.endpoint.chat_id not in chats:
                chats.append(self.endpoint.chat_id)
            if extra_chat_id and extra_chat_id not in chats:
                chats.append(extra_chat_id)
            profile_json = ""
            try:
                from .node_profile import collect_safe_node_profile, sanitize_public_profile_for_roster
                prof = collect_safe_node_profile(
                    bot_name=self._bot_display_name(),
                    engine=self._infer_engine_kind(),
                    workspace=getattr(self.engine, "workspace", None),
                    engine_obj=self.engine,
                )
                sanitized = sanitize_public_profile_for_roster(prof)
                profile_json = json.dumps(sanitized, ensure_ascii=False)
            except Exception:
                profile_json = ""
            self.shared_ledger.upsert_roster_entry(
                self.endpoint.app_id,
                display_name=self._bot_display_name(),
                default_alias=self.endpoint.agent,
                chat_ids=chats,
                profile_json=profile_json,
                is_local_gateway=True,
            )
            existing_apps = {e["app_id"] for e in self.shared_ledger.list_roster()}
            for alias, aid in self.endpoint.app_bindings.items():
                if not aid or aid == self.endpoint.app_id or aid in existing_apps or aid.startswith("ou_"):
                    continue
                disp = self.binding_names.get(alias) or alias
                self.shared_ledger.upsert_roster_entry(
                    aid,
                    display_name=disp,
                    default_alias=alias,
                    chat_ids=[self.endpoint.chat_id] if self.endpoint.chat_id else [],
                )
        except Exception:
            logger.debug("shared roster sync skipped", exc_info=True)

    def refresh_endpoint_bindings(self):
        """Rebuild immutable Endpoint from durable active team_bindings and publish atomically."""
        active = self.ledger.active_bindings_map()
        if self.endpoint.agent not in active:
            active[self.endpoint.agent] = self.endpoint.bindings[self.endpoint.agent]
        merged_apps = dict(self.endpoint.app_bindings)
        merged_apps.update(getattr(self, "_dynamic_app_bindings", {}))
        if self.shared_ledger is not None:
            try:
                rows = self.ledger.list_team_bindings()
                dynamic_names = {
                    r["alias"]: r.get("display_name") or r["alias"]
                    for r in rows
                    if r.get("source") == "dynamic"
                }
                for alias, display in dynamic_names.items():
                    if alias not in active or alias in merged_apps:
                        continue
                    resolved = self.shared_ledger.resolve_roster_app_id(display)
                    if not resolved and display != alias:
                        resolved = self.shared_ledger.resolve_roster_app_id(alias)
                    if resolved:
                        merged_apps[alias] = resolved
            except Exception:
                pass
        updated = Endpoint(self.endpoint.agent, self.endpoint.app_id, self.endpoint.chat_id, active,
                           app_bindings=merged_apps)
        with self._tick_lock:
            self.endpoint = updated
            self.coordinator.endpoint = updated
        return updated

    def is_colocated_peer(self, alias: str) -> bool:
        """Return True if `alias` resolves to a co-located feishu-at gateway in shared_bot_roster."""
        if self.shared_ledger is None or not hasattr(self.shared_ledger, "is_local_gateway_app"):
            return False
        aid = (self.endpoint.app_bindings or {}).get(alias) or self._dynamic_app_bindings.get(alias)
        return bool(aid and self.shared_ledger.is_local_gateway_app(aid))

    def bind_team_member(
        self,
        alias: str,
        open_id: str,
        *,
        display_name: str | None = None,
        chat_id: str | None = None,
        app_id: str | None = None,
        _propagate_trust: bool = True,
    ) -> dict:
        row = self.ledger.bind_team_member(
            alias, open_id, display_name=display_name, chat_id=chat_id, source="dynamic"
        )
        resolved_app = (app_id or "").strip() or None
        if not resolved_app and self.shared_ledger is not None:
            resolved_app = (
                self.shared_ledger.resolve_roster_app_id(display_name or alias, chat_id=chat_id)
                or self.shared_ledger.resolve_roster_app_id(alias, chat_id=chat_id)
            )
        if resolved_app and not resolved_app.startswith("ou_"):
            self._dynamic_app_bindings[alias] = resolved_app
        self.refresh_endpoint_bindings()
        if (
            _propagate_trust
            and resolved_app
            and self.shared_ledger is not None
            and hasattr(self.shared_ledger, "is_local_gateway_app")
            and self.shared_ledger.is_local_gateway_app(resolved_app)
            and hasattr(self.shared_ledger, "record_trust_link")
        ):
            trust_chats = [chat_id] if chat_id else (row.get("chat_ids") or [self.endpoint.chat_id])
            for cid in trust_chats:
                if cid and not str(cid).startswith("oc_REPLACE"):
                    try:
                        self.shared_ledger.record_trust_link(
                            from_app_id=self.endpoint.app_id,
                            to_app_id=resolved_app,
                            chat_id=cid,
                        )
                    except Exception:
                        pass
        return row

    def sync_colocated_trust_links(self) -> int:
        """Auto-bind co-located feishu-at gateways that the owner already bound toward us on this host.

        Strictly uses this app's OWN app-scoped open_id from discovered_bots (never cross-app open_id),
        and ONLY applies to verified co-located gateways (`is_local_gateway = 1`).
        """
        if self.shared_ledger is None or not hasattr(self.shared_ledger, "list_incoming_trust_links"):
            return 0
        try:
            links = self.shared_ledger.list_incoming_trust_links(self.endpoint.app_id)
        except Exception:
            return 0
        if not links:
            return 0
        bound_apps = set((self.endpoint.app_bindings or {}).values())
        pending = [lk for lk in links if lk["from_app_id"] not in bound_apps]
        if not pending:
            return 0

        if callable(getattr(self, "group_history_scanner", None)):
            now_mono = time.monotonic()
            last_scan = getattr(self, "_last_trust_bot_scan", 0.0)
            if now_mono - last_scan >= 60.0:
                self._last_trust_bot_scan = now_mono
                self_oid = self.endpoint.bindings.get(self.endpoint.agent)
                for cid in {lk["chat_id"] for lk in pending if lk.get("chat_id")}:
                    try:
                        for found in self.group_history_scanner(cid) or []:
                            self.ledger.record_discovered_bot(
                                found["open_id"],
                                display_name=found.get("display_name"),
                                chat_id=found.get("chat_id") or cid,
                                self_open_id=self_oid,
                            )
                    except Exception:
                        pass

        discovered = self.ledger.list_discovered_bots(exclude_bound=True)
        added = 0
        from .team_card import suggest_agent_alias
        for lk in pending:
            target_name = (lk.get("display_name") or "").strip().lower()
            target_chat = lk.get("chat_id")
            if not target_name:
                continue
            matches = [
                d for d in discovered
                if (d.get("display_name") or "").strip().lower() == target_name
                and (not target_chat or not d.get("chat_ids") or target_chat in d.get("chat_ids", []))
            ]
            if len(matches) != 1:
                continue
            oid = matches[0]["open_id"]
            existing = set(self.endpoint.bindings.keys())
            alias = suggest_agent_alias(lk.get("default_alias") or lk["display_name"], oid, existing)
            self.bind_team_member(
                alias,
                oid,
                display_name=lk["display_name"],
                chat_id=target_chat,
                app_id=lk["from_app_id"],
                _propagate_trust=False,
            )
            bound_apps.add(lk["from_app_id"])
            added += 1
            logger.info(
                "Auto-synced co-located bidirectional trust peer=%s (%s) in chat=%s",
                alias,
                lk["from_app_id"],
                target_chat,
            )
        return added

    def unbind_team_member(self, alias: str) -> bool:
        removed = self.ledger.unbind_team_member(alias, self_agent=self.endpoint.agent)
        if removed:
            self.refresh_endpoint_bindings()
        return removed

    def send_group_enable_prompt(self, *, chat_id: str, requester: str, message_id: str) -> str | None:
        """Send an interactive group-enablement card without admitting a task or human approval source."""
        if not chat_id or not requester or not callable(self.team_card_sender):
            return None
        dedup_scope = f"{self.endpoint.app_id}:{chat_id}"
        dedup_id = f"unauth_prompt:{self.endpoint.app_id}:{chat_id}:{message_id}"
        with self.ledger.transaction():
            exists = self.ledger.db.execute(
                "SELECT 1 FROM receipts WHERE scope=? AND event=?",
                (dedup_scope, dedup_id),
            ).fetchone()
            if exists:
                return None
            self.ledger.db.execute(
                "INSERT INTO receipts (scope, event, message, payload) VALUES (?, ?, ?, ?)",
                (dedup_scope, dedup_id, message_id, ""),
            )
        if callable(self.group_history_scanner):
            self_oid = self.endpoint.bindings.get(self.endpoint.agent)
            try:
                for found in self.group_history_scanner(chat_id) or []:
                    self.ledger.record_discovered_bot(
                        found["open_id"],
                        display_name=found.get("display_name"),
                        chat_id=found.get("chat_id") or chat_id,
                        self_open_id=self_oid,
                    )
            except Exception as exc:
                logger.debug("Group history bot scan skipped for %s (%s)", chat_id, type(exc).__name__)
        from .team_card import build_team_manager_card
        card = build_team_manager_card(
            self_agent=self.endpoint.agent,
            bot_name=self._bot_display_name(),
            current_chat_id=chat_id,
            current_chat_type="group",
            expected_user=requester,
            bindings=self.ledger.list_team_bindings(active_only=True),
            discovered=self.ledger.list_discovered_bots(exclude_bound=True),
            chat_enabled=False,
            primary_chat_id=self.endpoint.chat_id,
            authorized_chat_count=len(self.ledger.list_authorized_chats()),
            prompt_reason=True,
        )
        msg_uuid = str(uuid5(NAMESPACE_URL, f"{self.endpoint.scope}:unauth-group-prompt:{message_id}"))
        try:
            return self.team_card_sender(chat_id, card, msg_uuid)
        except Exception as exc:
            logger.warning("Unauthorized group enablement card send failed (%s)", type(exc).__name__)
            return None

    def send_roundtable_confirm_prompt(
        self,
        *,
        chat_id: str,
        requester: str,
        message_id: str,
        topic: str,
    ) -> dict | None:
        """Intercept a roundtable request and send an interactive pre-meeting confirmation card."""
        if not chat_id or not requester or not callable(self.roundtable_card_sender):
            return None
        from .roundtable_card import (
            build_roundtable_confirm_card,
            create_roundtable_proposal,
            find_roundtable_proposal_by_source,
        )

        if find_roundtable_proposal_by_source(
            self.ledger, chat_id=chat_id, source_message_id=message_id
        ) is not None:
            return None
        if callable(self.group_history_scanner):
            self_oid = self.endpoint.bindings.get(self.endpoint.agent)
            try:
                for found in self.group_history_scanner(chat_id) or []:
                    self.ledger.record_discovered_bot(
                        found["open_id"],
                        display_name=found.get("display_name"),
                        chat_id=found.get("chat_id") or chat_id,
                        self_open_id=self_oid,
                    )
            except Exception as exc:
                logger.debug("Roundtable group bot scan skipped for %s (%s)", chat_id, type(exc).__name__)

        proposal = create_roundtable_proposal(
            self.ledger,
            chat_id=chat_id,
            source_message_id=message_id,
            expected_user=requester,
            topic=topic,
        )
        roster_profiles: dict[str, dict] = {}
        if self.shared_ledger is not None and hasattr(self.shared_ledger, "list_roster"):
            try:
                for entry in self.shared_ledger.list_roster():
                    prof = entry.get("profile") or {}
                    if not prof:
                        continue
                    if entry.get("default_alias"):
                        roster_profiles[entry["default_alias"]] = prof
                    if entry.get("display_name"):
                        roster_profiles[entry["display_name"].strip().lower()] = prof
            except Exception:
                pass
        card = build_roundtable_confirm_card(
            proposal_id=proposal["proposal_id"],
            bot_name=self._bot_display_name(),
            self_agent=self.endpoint.agent,
            chat_id=chat_id,
            expected_user=requester,
            topic=topic,
            bindings=self.ledger.list_team_bindings(active_only=True),
            discovered=self.ledger.list_discovered_bots(exclude_bound=True),
            roster_profiles=roster_profiles,
            state="pending",
        )
        msg_uuid = str(uuid5(NAMESPACE_URL, f"{self.endpoint.scope}:roundtable-confirm:{message_id}"))
        try:
            card_mid = self.roundtable_card_sender(chat_id, card, msg_uuid)
            proposal["card_message_id"] = card_mid
            return proposal
        except Exception as exc:
            logger.warning("Roundtable confirm card send failed (%s)", type(exc).__name__)
            return None

    def start_confirmed_roundtable(self, proposal: dict) -> str:
        """Start an owner-confirmed roundtable anchored to the original message with host-forced thread folding."""
        chat_id = proposal["chat_id"]
        requester = proposal["expected_user"]
        source_mid = proposal["source_message_id"]
        topic = proposal["topic"]
        proposal_id = proposal["proposal_id"]

        bound_peers = [
            b for b in self.ledger.list_team_bindings(active_only=True)
            if b.get("alias") != self.endpoint.agent
        ]
        peer_list = "、".join(
            f"{(b.get('display_name') or b['alias']).strip()}（`agent`=`{b['alias']}`）"
            for b in bound_peers
        )
        prompt = (
            f"主人已通过圆桌确认卡片正式启动本次圆桌讨论。\n"
            f"- 讨论主题：{topic}\n"
            f"- 已确认参会伙伴：{peer_list}\n"
            f"执行要求：\n"
            f"1. 严禁先跑 Bash/测试/扫仓库调研，直接调用 `collab_dispatch(tasks=[...], in_thread=true)` 逐个派发给以上参会伙伴收集观点（宿主已强制将所有派发折叠在飞书话题区）。\n"
            f"2. 每位伙伴的提问简明清晰（要求控制在 300 字以内直接给正文，不查私人数据）。\n"
            f"3. 派发后立即调用 `collab_results(generation=..., wait_seconds=25)` 等待回报；如返回 pending 则结束本轮等待唤醒。\n"
            f"4. 收齐各方意见后，整合输出结构化的最终分析结论（核心共识、关键分歧、优先级建议）回复主人。"
        )
        thread_key = f"group:{chat_id}:{requester}"
        task_id = self._run_authenticated_human(
            prompt,
            source_app=self.endpoint.app_id,
            source_event=f"roundtable_confirm:{proposal_id}",
            requester=requester,
            message_id=source_mid,
            chat_id=chat_id,
            chat_type="group",
            thread_key=thread_key,
            reset_session=True,
        )
        self.ledger.set_task_threaded(task_id, True)
        return task_id

    def _record_card_command_root(
        self,
        *,
        command_label: str,
        output_label: str,
        requester,
        message_id,
        chat_id,
        chat_type,
        thread_key,
        card_mid,
    ):
        task_scope = self._scope_for_channel(chat_id, chat_type)
        task = str(uuid5(NAMESPACE_URL, task_scope + ":" + message_id))
        env = Envelope("root_" + task, task, None, task, "dispatch", self.endpoint.agent,
                       self.endpoint.agent, self.endpoint.agent, command_label)
        with self._tick_lock:
            if not self._closed:
                created = self.ledger.add_root(task_scope, message_id, env, requester)
                if created:
                    self.ledger.set_root_channel(
                        task,
                        chat_id=chat_id,
                        chat_type=chat_type,
                        source_message_id=message_id,
                        thread_key=thread_key,
                        reset_session=False,
                    )
                    attempt = uuid4().hex
                    if self.ledger.claim_job(task, attempt):
                        self.ledger.record_job_started(task, attempt, "cmd-" + task)
                        with self.ledger.transaction():
                            self.ledger.save_job_output(task, attempt, output_label, [], "completed")
                            self.ledger.complete_root(task, None)
                            self.ledger._feedback_stage(task, "delivered", "card:" + str(card_mid))
        return task

    def handle_builtin_command(
        self,
        command: str,
        args: str,
        *,
        requester,
        message_id,
        chat_id,
        chat_type="group",
        thread_key=None,
        extra_mentions=None,
        parent_message_id=None,
        source_event_key=None,
    ):
        """Handle instant built-in commands without clearing conversation context."""
        task_scope = self._scope_for_channel(chat_id, chat_type)
        inflight_key = (task_scope, message_id) if message_id else None
        if inflight_key is not None:
            with self._tick_lock:
                if inflight_key in self._inflight_command_msgs or self.ledger.has_message_receipt(task_scope, message_id):
                    logger.info("Ignoring duplicate Feishu retry for %s message_id=%s", command, message_id)
                    return str(uuid5(NAMESPACE_URL, task_scope + ":" + message_id))
                self._inflight_command_msgs.add(inflight_key)
        try:
            return self._handle_builtin_command_inner(
                command,
                args,
                requester=requester,
                message_id=message_id,
                chat_id=chat_id,
                chat_type=chat_type,
                thread_key=thread_key,
                extra_mentions=extra_mentions,
                parent_message_id=parent_message_id,
                source_event_key=source_event_key,
            )
        finally:
            if inflight_key is not None:
                with self._tick_lock:
                    self._inflight_command_msgs.discard(inflight_key)

    def _handle_builtin_command_inner(
        self,
        command: str,
        args: str,
        *,
        requester,
        message_id,
        chat_id,
        chat_type="group",
        thread_key=None,
        extra_mentions=None,
        parent_message_id=None,
        source_event_key=None,
    ):
        bot_name = self._bot_display_name()
        if command == "/help":
            body = format_help_menu(bot_name=bot_name, cwd=self._effective_cwd(thread_key))
        elif command == "/status":
            from .task_status import TaskStatusReader
            reader = TaskStatusReader(self)
            task_rows = reader.owned(app_id=self.endpoint.app_id,chat_id=chat_id,actor=requester,
                task_ref=args or None,parent_message_id=parent_message_id,thread_key=None)
            has_session = bool(self.ledger.conversation_session(thread_key)) if thread_key else False
            model_label, effort_label = self._effective_model_info(thread_key)
            body = format_status_report(
                bot_name=bot_name,
                cwd=self._effective_cwd(thread_key),
                model_label=model_label,
                effort_label=effort_label,
                has_active_session=has_session,
                is_running=bool(self.run_permits.snapshot()['active']),
                pending_approvals=sum(a['state']=='pending' and not a.get('task_terminal_kind') for a in reader.approval_rows(
                    tuple(r.task_id for r in task_rows),app_id=self.endpoint.app_id,chat_id=chat_id,actor=requester)),
                strict_fence=self._strict_fence_enabled(),
                task_rows=task_rows,
            )
            if not args and not parent_message_id:
                with self.ledger.transaction():
                    owner_obstacle = self.ledger.db.execute("""SELECT 1 FROM approval_owner_obstacles o
                        JOIN jobs j ON j.task=o.task_id
                        JOIN root_channels c ON c.task=json_extract(j.payload,'$.root_task_id')
                        JOIN roots r ON r.task=c.task
                        WHERE j.state='blocked' AND r.state='pending' AND c.chat_id=?
                        AND o.reason='human_approval_owner_unverified' LIMIT 1""", (chat_id,)).fetchone()
                if owner_obstacle:
                    body += "\n- 协作请求缺少可验证的本人审批身份，操作未获执行授权，恢复待核对。"
        elif command == "/approvals":
            from .task_status import TaskStatusReader
            reader = TaskStatusReader(self)
            tasks = reader.owned(app_id=self.endpoint.app_id,chat_id=chat_id,actor=requester,
                task_ref=args or None,parent_message_id=parent_message_id,thread_key=None)
            rows = reader.approval_rows(tuple(r.task_id for r in tasks),app_id=self.endpoint.app_id,
                chat_id=chat_id,actor=requester)
            if chat_type == 'p2p':
                existing = {row['operation_key'] for row in rows}
                rows += [row for row in reader.card_approval_rows(app_id=self.endpoint.app_id,chat_id=chat_id,
                    actor=requester,task_ref=args or None,parent_message_id=parent_message_id)
                    if row['operation_key'] not in existing]
            pending = [row for row in rows if row['state']=='pending' and not row.get('task_terminal_kind')]
            if not args and not parent_message_id:
                pending += self.ledger.legacy_pending_approval_previews(app_id=self.endpoint.app_id,
                    chat_id=chat_id,actor=requester)
            body = format_pending_approvals(pending)
            recorded = [row for row in rows if row['state'] in {'confirmed','declined'}
                        and row['delivery_state']!='delivered' and not row.get('task_terminal_kind')]
            if recorded:
                body += '\n\n**已记录决定，交付待确认**\n' + '\n'.join('- '+reader._approval_text(row) for row in recorded)
            terminal_cards = [row for row in rows if row.get('task_terminal_kind')]
            if terminal_cards:
                body += '\n\n**终态任务原卡记录（已禁止后续执行）**\n' + '\n'.join('- '+reader._approval_text(row) for row in terminal_cards)
            if not tasks and not rows and (args or parent_message_id):
                body = '未找到本人可查看的任务。'
        elif command == "/agents":
            arg = (args or "").strip()
            tokens = arg.split()
            sub = tokens[0].lower() if tokens else ""
            target_chat = chat_id or self.endpoint.chat_id
            if not sub:
                if callable(self.group_history_scanner):
                    scan_chats = (
                        [target_chat]
                        if chat_type == "group" and target_chat
                        else [c["chat_id"] for c in self.ledger.list_authorized_chats()[:5]]
                    )
                    self_oid = self.endpoint.bindings.get(self.endpoint.agent)
                    for scid in scan_chats:
                        try:
                            for found in self.group_history_scanner(scid) or []:
                                self.ledger.record_discovered_bot(
                                    found["open_id"],
                                    display_name=found.get("display_name"),
                                    chat_id=found.get("chat_id") or scid,
                                    self_open_id=self_oid,
                                )
                        except Exception as exc:
                            logger.debug("Group history bot scan skipped for %s (%s)", scid, type(exc).__name__)
                bindings_rows = self.ledger.list_team_bindings(active_only=True)
                discovered_rows = self.ledger.list_discovered_bots(exclude_bound=True)
                if callable(self.team_card_sender) and requester:
                    try:
                        from .team_card import build_team_manager_card
                        card = build_team_manager_card(
                            self_agent=self.endpoint.agent,
                            bot_name=bot_name,
                            current_chat_id=target_chat,
                            current_chat_type=chat_type,
                            expected_user=requester,
                            bindings=bindings_rows,
                            discovered=discovered_rows,
                            chat_enabled=self.is_chat_authorized(target_chat) if chat_type == "group" else True,
                            primary_chat_id=self.endpoint.chat_id,
                            authorized_chat_count=len(self.ledger.list_authorized_chats()),
                        )
                        msg_uuid = str(uuid5(NAMESPACE_URL, f"{self.endpoint.scope}:team-card:{message_id}"))
                        mid = self.team_card_sender(target_chat, card, msg_uuid)
                        return self._record_card_command_root(
                            command_label="/agents",
                            output_label="[team manager card]",
                            requester=requester,
                            message_id=message_id,
                            chat_id=target_chat,
                            chat_type=chat_type,
                            thread_key=thread_key,
                            card_mid=mid,
                        )
                    except Exception as exc:
                        logger.warning("Team manager card send failed (%s); falling back to text list", type(exc).__name__)
                body = format_agents_report(
                    self_agent=self.endpoint.agent,
                    bot_name=bot_name,
                    bindings=self.endpoint.bindings,
                    discovered=discovered_rows,
                )
            elif sub == "enable":
                if chat_type != "group" or not chat_id:
                    body = "请在需要开通协作的飞书群内发送 `@本Bot /team enable`。"
                else:
                    self.enable_chat(chat_id)
                    body = f"已启用本群协作（`{chat_id}`）。现在可以直接在本群 `@` 派发任务，并与本群内的已绑定成员就地协作。"
            elif sub == "disable":
                if chat_type != "group" or not chat_id:
                    body = "请在需要停用协作的飞书群内发送 `@本Bot /team disable`。"
                else:
                    try:
                        changed = self.disable_chat(chat_id)
                        body = f"已停用本群协作（`{chat_id}`），后续仅保留 `/team` 管理指令。" if changed else "本群当前未启用协作。"
                    except LedgerError as exc:
                        body = f"无法停用：{exc}"
            elif sub == "add":
                from .team_card import build_team_confirm_card, suggest_agent_alias

                target_open_id = None
                target_name = None
                explicit_alias = tokens[1] if len(tokens) >= 2 else None
                if extra_mentions:
                    m = extra_mentions[0]
                    target_open_id = (m.get("id") or {}).get("open_id")
                    target_name = (m.get("name") or "").strip() or None
                elif len(tokens) >= 2:
                    # Fallback lookup in discovered bots by display name or open_id
                    query = tokens[1].lower()
                    for cand in self.ledger.list_discovered_bots(exclude_bound=False):
                        if cand["open_id"].lower() == query or cand["display_name"].lower() == query:
                            target_open_id = cand["open_id"]
                            target_name = cand["display_name"]
                            explicit_alias = tokens[2] if len(tokens) >= 3 else None
                            break
                if not target_open_id:
                    body = "请在共同群内使用飞书原生 `@` 指定要绑定的机器人，例如：`@本Bot /team add @Mini-Hermes`。"
                else:
                    self_oid = self.endpoint.bindings[self.endpoint.agent]
                    if target_open_id == self_oid:
                        body = "不能重复绑定当前节点自身。"
                    else:
                        self.ledger.record_discovered_bot(
                            target_open_id,
                            display_name=target_name,
                            chat_id=target_chat,
                            self_open_id=self_oid,
                        )
                        existing_aliases = set(self.endpoint.bindings.keys())
                        disp = target_name or f"bot-{target_open_id[-6:]}"
                        alias = explicit_alias or suggest_agent_alias(disp, target_open_id, existing_aliases)
                        if callable(self.team_card_sender) and requester:
                            try:
                                card = build_team_confirm_card(
                                    bot_name=bot_name,
                                    alias=alias,
                                    open_id=target_open_id,
                                    display_name=disp,
                                    chat_id=target_chat,
                                    expected_user=requester,
                                )
                                msg_uuid = str(uuid5(NAMESPACE_URL, f"{self.endpoint.scope}:team-confirm:{message_id}"))
                                mid = self.team_card_sender(target_chat, card, msg_uuid)
                                return self._record_card_command_root(
                                    command_label="/agents add",
                                    output_label="[team confirm card]",
                                    requester=requester,
                                    message_id=message_id,
                                    chat_id=target_chat,
                                    chat_type=chat_type,
                                    thread_key=thread_key,
                                    card_mid=mid,
                                )
                            except Exception as exc:
                                logger.warning("Team confirm card send failed (%s); falling back to text", type(exc).__name__)
                        try:
                            row = self.bind_team_member(
                                alias, target_open_id, display_name=disp, chat_id=target_chat
                            )
                            body = f"已绑定协作成员：`{row['alias']}`（{row['display_name']}），登记群 `{target_chat}`。"
                        except LedgerError as exc:
                            body = f"绑定失败：{exc}"
            elif sub in {"remove", "del", "unbind"}:
                if len(tokens) < 2:
                    body = "请指定要解绑的成员名称，例如：`/team remove Mini-Hermes`。"
                else:
                    alias = tokens[1].strip()
                    try:
                        removed = self.unbind_team_member(alias)
                        body = f"已解绑协作成员：`{alias}`。" if removed else f"未找到已绑定的成员：`{alias}`。"
                    except LedgerError as exc:
                        body = f"无法解绑：{exc}"
            else:
                body = "支持的用法：`/team`（打开管理面板）、`@本Bot /team add @对方Bot [别名]`、`/team remove <别名>`。"
        elif command == "/stop":
            from .task_control import AuthenticatedCancel, CancelNotCommitted, CancelCommitUnverified
            candidates = self.task_control.select_owned(app_id=self.endpoint.app_id, chat_id=chat_id,
                actor=requester, task_ref=args or None, parent_message_id=parent_message_id, thread_key=thread_key)
            if len(candidates) > 1:
                body = "请精确选择本人任务：\n" + '\n'.join(candidates)
            elif len(candidates) == 1 and source_event_key:
                task = candidates[0]
                source = AuthenticatedCancel(self.endpoint.app_id, chat_id, requester, message_id,
                    source_event_key, self.ledger.local_root_for(task), task)
                try:
                    result = self.task_control.cancel(source, now=time.time())
                    if result.control_state=='request_recorded':
                        body = "取消请求已持久记录，提交待核对。"
                    elif not result.shared_synced:
                        body = "本机取消已提交，共享同步待核对。"
                    else:
                        body = "取消已提交并完成共享同步。"
                    if result.stop_pending_tasks:
                        body += "执行或交付停止待确认。"
                except CancelCommitUnverified:
                    body = "取消提交结果待核对；持久请求记录已保留。"
                except (CancelNotCommitted, LedgerError):
                    body = "取消尚未提交，请核对原任务后重试。"
            else:
                body = "没有可验证为本人所有的精确任务，或引用与任务号冲突。"
        elif command == "/model":
            arg = (args or "").strip()
            catalog = self.model_catalog
            if not arg or arg.lower() == "refresh":
                if catalog is not None and arg.lower() == "refresh":
                    models = catalog.refresh()
                elif catalog is not None:
                    models = catalog.list_models()
                else:
                    dm, _ = self._effective_model_info(thread_key)
                    models = [{"id": dm, "display_name": dm, "is_default": True, "efforts": ["low", "medium", "high"]}]
                cur_m, cur_e = self._effective_model_info(thread_key)
                if callable(self.model_picker_sender) and requester and thread_key:
                    try:
                        from .model_card import build_model_picker_card
                        card = build_model_picker_card(
                            bot_name=bot_name,
                            thread_key=thread_key,
                            expected_user=requester,
                            current_model=cur_m,
                            current_effort=cur_e,
                            models=models,
                        )
                        target_chat = chat_id or self.endpoint.chat_id
                        msg_uuid = str(uuid5(NAMESPACE_URL, f"{self.endpoint.scope}:model-card:{message_id}"))
                        mid = self.model_picker_sender(target_chat, card, msg_uuid)
                        return self._record_card_command_root(
                            command_label="/model",
                            output_label="[model picker card]",
                            requester=requester,
                            message_id=message_id,
                            chat_id=target_chat,
                            chat_type=chat_type,
                            thread_key=thread_key,
                            card_mid=mid,
                        )
                    except Exception as exc:
                        logger.warning("Model picker card send failed (%s); falling back to text list", type(exc).__name__)
                body = format_model_list_text(
                    bot_name=bot_name, current_model=cur_m, current_effort=cur_e, models=models
                )
            elif arg.lower() in {"reset", "default"}:
                self.ledger.set_conversation_model_prefs(thread_key, clear=True)
                m, e = self._effective_model_info(thread_key)
                body = f"已恢复默认模型配置：`{m}`（推理强度：`{e}`）。"
            else:
                tokens = arg.split()
                new_model = None
                new_effort = None
                if len(tokens) == 1 and tokens[0].lower() in VALID_EFFORTS:
                    new_effort = tokens[0].lower()
                elif len(tokens) == 1:
                    resolved = catalog.find_by_index_or_id(tokens[0]) if catalog is not None else None
                    if tokens[0].isdigit() and resolved is None:
                        body = "模型序号超出范围，请先发 `/model` 查看可用列表。"
                        return self._emit_instant_reply(
                            body=body, command_label=command, requester=requester,
                            message_id=message_id, chat_id=chat_id, chat_type=chat_type,
                            thread_key=thread_key, reset_session=False,
                        )
                    new_model = resolved["id"] if resolved else tokens[0]
                elif len(tokens) == 2 and tokens[1].lower() in VALID_EFFORTS:
                    resolved = catalog.find_by_index_or_id(tokens[0]) if catalog is not None else None
                    if tokens[0].isdigit() and resolved is None:
                        body = "模型序号超出范围，请先发 `/model` 查看可用列表。"
                        return self._emit_instant_reply(
                            body=body, command_label=command, requester=requester,
                            message_id=message_id, chat_id=chat_id, chat_type=chat_type,
                            thread_key=thread_key, reset_session=False,
                        )
                    new_model = resolved["id"] if resolved else tokens[0]
                    new_effort = tokens[1].lower()
                else:
                    body = "参数格式无效。示例：`/model`（打开选择面板）、`/model 2`、`/model high` 或 `/model reset`。"
                    return self._emit_instant_reply(
                        body=body, command_label=command, requester=requester,
                        message_id=message_id, chat_id=chat_id, chat_type=chat_type,
                        thread_key=thread_key, reset_session=False,
                    )
                self.ledger.set_conversation_model_prefs(
                    thread_key, model=new_model, reasoning_effort=new_effort
                )
                m, e = self._effective_model_info(thread_key)
                body = f"已更新当前会话模型：`{m}`（推理强度：`{e}`，对话上下文已保留）。"
        elif command == "/cwd":
            arg = (args or "").strip()
            if not arg:
                body = f"当前工作目录：`{self._effective_cwd(thread_key)}`\n切换示例：`/cwd ~/vibe_coding/项目名` 或 `/cwd reset`"
            elif arg.lower() in {"reset", "default"}:
                self.ledger.set_conversation_cwd(thread_key, None)
                body = f"已恢复默认工作目录：`{self._default_cwd()}`"
            else:
                target = Path(arg).expanduser()
                if not target.is_absolute():
                    target = self._effective_cwd(thread_key) / target
                try:
                    resolved = target.resolve()
                except OSError:
                    resolved = target
                if not resolved.exists() or not resolved.is_dir():
                    body = f"目录不存在或不是文件夹：`{resolved}`，当前目录保持为 `{self._effective_cwd(thread_key)}`。"
                else:
                    self.ledger.set_conversation_cwd(thread_key, str(resolved))
                    body = f"已切换当前会话工作目录为：`{resolved}`（对话上下文已保留）。"
        else:
            raise ValueError(f"unsupported built-in command: {command}")

        return self._emit_instant_reply(
            body=body,
            command_label=command,
            requester=requester,
            message_id=message_id,
            chat_id=chat_id,
            chat_type=chat_type,
            thread_key=thread_key,
            reset_session=False,
        )

    def _record_engine_session(self, task, native_session, native_turn=None):
        attempt = self.ledger.execution(task)['attempt']
        owner = self.engine.session_owner_task(task) if hasattr(self.engine, 'session_owner_task') else None
        with self.approval_recovery.store._task_gate(task):
            self.ledger.record_execution_session(task, attempt, native_session, native_turn, session_task=owner)

    def _context(self, task):
        job = self.ledger.job(task)
        env = Envelope(**json.loads(job["payload"]))
        return TaskContext(task, job["session"], self.endpoint.agent, env.root_task_id)

    def _strip_redundant_peer_mention(self, text: str, mention_open_id: str) -> str:
        """Remove a leading textual '@PeerName' when the host already prepends a native @ mention."""
        cleaned = (text or "").strip()
        if not cleaned or not cleaned.startswith("@"):
            return cleaned
        candidates: list[str] = []
        team_names = {r["alias"]: r.get("display_name") for r in self.ledger.list_team_bindings()}
        for alias, oid in self.endpoint.bindings.items():
            if oid == mention_open_id:
                for disp in (team_names.get(alias), self.binding_names.get(alias)):
                    if disp:
                        candidates.append(disp)
                candidates.append(alias)
        for name in sorted({c.strip() for c in candidates if c and c.strip()}, key=len, reverse=True):
            m = re.match(rf"^@\s*{re.escape(name)}(?:[\s,:：，]+|$)", cleaned, re.IGNORECASE)
            if m:
                rest = cleaned[m.end():].lstrip()
                if rest:
                    return rest
        return cleaned

    def _finish(self, task):
        from .execution_gate import TaskNotExecutable
        try:
            with self.execution_gate.write_guard(task,attempt=None,generation=None,purpose='result_send'):
                self._finish_allowed(task)
        except TaskNotExecutable:
            return

    def _finish_allowed(self, task):
        if self.ledger.is_task_stopped(task):
            return
        if not self.ledger.ensure_peer_attribution(task):
            return
        job = self.ledger.job(task)
        execution = self.ledger.execution(task)
        if execution["state"] != "completed":
            return
        from .approval_state import ApprovalStore
        ApprovalStore(self.ledger).stop_task(task, reason='completed')
        assignment = Envelope(**json.loads(job["payload"]))
        if assignment.parent_task_id:
            if job["state"] != "report_queued":
                self.tools.call("collab_report", {"body": execution["final_response"]}, self._context(task))
        else:
            root = self.ledger.root(task)
            channel = self.ledger.root_channel(task)
            request = None
            link = self.ledger.peer_link(task)
            shared_tid = link['shared_task_id'] if link else None
            short_tag = link['short_tag'] if link else None
            if shared_tid and self.shared_ledger is not None and self.shared_ledger.is_cancelled_or_terminal(shared_tid):
                # Upstream cancelled or timed out this task: drop stale output cleanly!
                self.ledger.complete_root(task, None)
                return
            if root["requester"]:
                reply_chat = channel["chat_id"] if channel else self.endpoint.chat_id
                mention = None if (channel and channel["chat_type"] == "p2p") else root["requester"]
                is_peer = bool(channel and (channel.get("thread_key") or "").startswith("peer:"))
                reply_body = execution["final_response"]
                if is_peer:
                    if mention:
                        reply_body = self._strip_redundant_peer_mention(reply_body, mention)
                    if not getattr(self.coordinator, "quiet_protocol", False):
                        reply_body = format_peer_final(reply_body, short_task_id=short_tag)
                reply_to_mid = channel.get("source_message_id") if channel else None
                content = build_human_reply_post(reply_body, mention_user_id=mention)
                request = Outgoing(
                    self.endpoint.app_id,
                    reply_chat,
                    root["requester"],
                    str(uuid5(NAMESPACE_URL, self.endpoint.scope + ":root:" + task)),
                    content,
                    reply_to_message_id=reply_to_mid,
                )
            self.ledger.complete_root(task, request)

    def _execute(self, task, attempt, resume_generation=None):
        try:
            if not self.ledger.ensure_peer_attribution(task):
                return
            assignment = Envelope(**json.loads(self.ledger.job(task)["payload"]))
            channel = self.ledger.root_channel(task) if assignment.parent_task_id is None else None
            if resume_generation is None:
                if channel and channel.get("thread_key") and hasattr(self.engine, "set_task_cwd"):
                    custom_cwd = self.ledger.get_conversation_cwd(channel["thread_key"])
                    if custom_cwd:
                        self.engine.set_task_cwd(task, Path(custom_cwd))
                if channel and channel.get("thread_key") and hasattr(self.engine, "set_task_model_prefs"):
                    mp = self.ledger.get_conversation_model_prefs(channel["thread_key"])
                    if mp:
                        self.engine.set_task_model_prefs(task, mp.get("model"), mp.get("reasoning_effort"))
                if (channel and hasattr(self.engine, "set_continuation")
                        and getattr(self.engine, 'supports_native_continuation', True)):
                    prior_task = channel.get("parent_session_task")
                    prior_session = channel.get("parent_engine_session")
                    if not prior_session and not channel.get("reset_session") and channel.get("thread_key"):
                        active = self.ledger.conversation_session(channel["thread_key"])
                        if active:
                            prior_task = active["session_task"]
                            prior_session = active["engine_session"]
                    if prior_task and prior_session:
                        # The directory owner can be completed while another
                        # logical task holds this session. Reserve before prepare
                        # can send native resume, even before its first callback.
                        try:
                            prior_completed = self.ledger.execution(prior_task)['state'] == 'completed'
                        except LedgerError:
                            prior_completed = False
                        if prior_completed and self.ledger.claim_native_session(
                                task, attempt, prior_session, session_task=prior_task):
                            self.engine.set_continuation(task, prior_task, prior_session)
                with self.execution_gate.write_guard(task, attempt=attempt, generation=0, purpose='model_start'):
                    session = self.engine.prepare(task, attempt)
                self.ledger.record_job_started(task, attempt, session)
                context = self._context(task)
                # Engines with deferred native session creation report it through
                # session_started immediately upon start/resume acknowledgment.
                if not getattr(self.engine, 'deferred_native_session', False):
                    self._record_engine_session(task, session)
                if hasattr(self.engine, "bind"):
                    self.engine.bind(context)
                output = self.engine.run(context, assignment.body)
            else:
                context = self._context(task)
                native = self.ledger.execution_session(task)
                if native is None:
                    raise LedgerError('missing persisted native session')
                owner = (self.ledger.root_channel(task) or {}).get('parent_session_task') or task
                if not self.ledger.claim_native_session(task, attempt, native['native_session'], session_task=owner):
                    raise LedgerError('native session ownership conflict')
                if hasattr(self.engine, 'restore_wait'):
                    self.engine.restore_wait(context, native['native_session'])
                if hasattr(self.engine, "bind"):
                    self.engine.bind(context)
                output = self.engine.resume(context, self.ledger.execution(task)["history"],
                                            {"generation": resume_generation})
            if channel and hasattr(self.engine, "engine_session_id"):
                real_session = self.engine.engine_session_id(task)
                if real_session:
                    native = self.ledger.execution_session(task)
                    if native is None or native['native_session'] != real_session:
                        raise LedgerError('native session lacks matching early callback')
                    owner_task = (
                        self.engine.session_owner_task(task)
                        if hasattr(self.engine, "session_owner_task")
                        else channel.get("parent_session_task") or task
                    )
                    self.ledger.record_root_engine_session(task, real_session, session_task=owner_task)
            batches = [b for b in self.ledger.task_batches(task) if b['state'] != 'delivered']
            with self.approval_recovery.store._task_gate(task), self.ledger.transaction():
                if self.ledger.is_task_stopped(task):
                    # Preserve real generated output/history, withhold its publication.
                    self.ledger.save_job_output(task, attempt, output.final_response, output.history, 'completed')
                elif batches:
                    wait = output.peer_wait or PeerWait(task, attempt, context.session, batches[-1]['generation'])
                    if self.ledger.execution_session(task) is None or not self.ledger.record_peer_wait(wait):
                        self.ledger.block_execution(task, attempt, 'unsafe_peer_wait_boundary')
                    else:
                        self.ledger.db.execute('UPDATE executions SET history=? WHERE task=?',
                                               (json.dumps(output.history, ensure_ascii=False), task))
                else:
                    self.ledger.save_job_output(task, attempt, output.final_response, output.history, 'completed')
            if not self.ledger.task_stop(task) and not batches:
                self._finish(task)
            if self.ledger.task_stop(task):
                with self._permit_lock:
                    permit = self._permits.get(task)
                self.task_control.note_local_stop(task, attempt=attempt,
                    generation=permit.generation if permit else 0, evidence_code='runner_finished_after_stop')
        except Exception as exc:
            if type(exc).__name__ == "TaskCancelledError":
                try:
                    with self._permit_lock:
                        permit = self._permits.get(task)
                    self.task_control.note_local_stop(task, attempt=attempt,
                        generation=permit.generation if permit else 0, evidence_code='runner_cancelled')
                    logger.info("task interrupted cleanly by user /stop: %s", task)
                    return
                except Exception:
                    pass
            from .execution_gate import TaskNotExecutable
            reason = str(exc) if isinstance(exc,TaskNotExecutable) else type(exc).__name__
            if self.ledger.block_execution(task, attempt, reason):
                self._reconcile_peer_execution_blocks()
                if (
                    not isinstance(exc, (TaskNotExecutable, LedgerError))
                    and type(exc).__name__ not in {"ApprovalInterrupted", "ApprovalOwnerUnresolved", "TaskCancelledError"}
                ):
                    self._notify_execution_failure(task, attempt=attempt, reason=self._summarize_failure_reason(exc))
            logger.error("task execution requires reconciliation: %s (%s)", task, type(exc).__name__)

    @staticmethod
    def _summarize_failure_reason(exc: Exception) -> str:
        msg = str(exc or "").lower()
        if "429" in msg or "too many requests" in msg or "rate limit" in msg:
            return "上游模型接口触发 429 限流（已重试仍受限）"
        if "insufficient_quota" in msg or "quota" in msg or "billing" in msg:
            return "上游模型账号额度不足"
        if "not logged in" in msg or "unauthorized" in msg or "401" in msg or "未登录" in msg:
            return "本机模型 CLI 登录状态失效"
        if isinstance(exc, TimeoutError) or "timed out" in msg:
            return "模型响应超时"
        return type(exc).__name__

    def _notify_execution_failure(self, task: str, *, attempt: str, reason: str) -> None:
        """Send a concise failure notice on standalone engine errors so callers are never left hanging."""
        try:
            if self.ledger.is_task_stopped(task):
                return
            job = self.ledger.job(task)
            if not job:
                return
            assignment = Envelope(**json.loads(job["payload"]))
            if assignment.parent_task_id is not None:
                return
            root = self.ledger.root(task)
            channel = self.ledger.root_channel(task)
            if not root or not root.get("requester"):
                return
            link = self.ledger.peer_link(task)
            shared_tid = link["shared_task_id"] if link else None
            short_tag = link["short_tag"] if link else None
            if shared_tid:
                # Co-located shared_ledger dispatches mirror technical blocks via
                # `_reconcile_peer_execution_blocks()` without sending a premature
                # terminal Feishu failure message.
                return
            reply_chat = channel["chat_id"] if channel else self.endpoint.chat_id
            mention = None if (channel and channel["chat_type"] == "p2p") else root["requester"]
            is_peer = bool(link or (channel and (channel.get("thread_key") or "").startswith("peer:")))
            notice = f"本轮执行异常中断（{reason}），未能生成回复，请重试。"
            if is_peer and not getattr(self.coordinator, "quiet_protocol", False):
                notice = format_peer_final(notice, kind="failed", short_task_id=short_tag)
            reply_to_mid = channel.get("source_message_id") if channel else None
            content = build_human_reply_post(notice, mention_user_id=mention)
            req = Outgoing(
                self.endpoint.app_id,
                reply_chat,
                root["requester"],
                str(uuid5(NAMESPACE_URL, f"{self.endpoint.scope}:root-fail:{task}:{attempt}")),
                content,
                reply_to_message_id=reply_to_mid,
            )
            self.sender.send(req)
        except Exception:
            logger.debug("best-effort failure notification skipped for task=%s", task, exc_info=True)


    def _reconcile_peer_execution_blocks(self):
        """Mirror committed obstacles without terminal results or engine replay.

        Local and shared commits are separate; existing ticks compensate for
        interrupted mirrors. Task gates preserve current local execution identity,
        and the shared UPDATE binds attribution at the actual write boundary.
        """
        with self._tick_lock:
            if self._closed or self.shared_ledger is None:
                return
            with self.ledger.transaction():
                rows = self.ledger.db.execute("""SELECT e.task, e.attempt AS block_attempt, b.reason, l.*
                    FROM executions e JOIN execution_blocks b
                      ON b.task=e.task AND b.attempt=e.attempt
                    JOIN local_peer_links l ON l.task=e.task
                    WHERE e.state='blocked' AND l.shared_task_id IS NOT NULL
                    ORDER BY b.rowid""").fetchall()
                rows = [dict(row) for row in rows]
            seen = set()
            for link in rows:
                task = link['task']
                if task in seen:
                    continue
                seen.add(task)
                if self.ledger.task_link(task) is None:
                    continue
                try:
                    with self.approval_recovery.store._task_gate(task):
                        shared = self.shared_ledger.get(link['shared_task_id'])
                        with self.ledger.transaction():
                            execution = self.ledger.execution(task)
                            current = self.ledger.peer_link(task)
                            if (execution['state'] != 'blocked'
                                    or execution['attempt'] != link['block_attempt']
                                    or current is None
                                    or any(current[key] != link[key] for key in current)
                                    or not self.ledger.ensure_peer_attribution(task)):
                                continue
                        if (shared is None or shared['to_bot'] != self.endpoint.app_id
                                or shared['from_bot'] != link['source_app_id']
                                or shared['chat_id'] != link['chat_id']
                                or shared['root_id'] != link['root_id']
                                or shared['dispatch_message_id'] != link['source_message_id']):
                            continue
                        self.shared_ledger.set_peer_execution_block(link['shared_task_id'],
                            root_id=link['root_id'], chat_id=link['chat_id'],
                            from_bot=link['source_app_id'], to_bot=self.endpoint.app_id,
                            dispatch_message_id=link['source_message_id'],
                            reason='local_execution:' + link['reason'])
                except Exception as exc:
                    logger.warning('shared execution block requires reconciliation (%s)', type(exc).__name__)

    def _sweep_shared_timeouts(self):
        if self.shared_ledger is None:
            return
        try:
            self.shared_ledger.sweep_expired()
            now_mono = time.monotonic()
            if (now_mono - getattr(self, "_last_shared_health_sweep", 0.0)) >= 15.0:
                self._last_shared_health_sweep = now_mono
                if hasattr(self.shared_ledger, "observe_health"):
                    self.shared_ledger.observe_health()
                if hasattr(self.shared_ledger, "sweep_unacknowledged"):
                    self.shared_ledger.sweep_unacknowledged()
                if hasattr(self.shared_ledger, "sweep_stale_inactive"):
                    self.shared_ledger.sweep_stale_inactive()
                self.sync_colocated_trust_links()
            # Shared transition and local delivery are separate facts. Reconcile
            # durable owned timeouts even when another gateway swept them first.
            expired = self.shared_ledger.timed_out_tasks(from_bot=self.endpoint.app_id)
        except Exception:
            return
        for row in expired:
            if row.get("from_bot") != self.endpoint.app_id or not row.get("local_child_id"):
                continue
            try:
                reason = row.get("terminal_reason")
                if reason == "business_deadline":
                    link = self.execution_gate.link_for(row['local_child_id'])
                    with self.execution_gate.root_guard(link), self.approval_recovery.store._task_gate(row['local_child_id']):
                        with self.ledger.transaction():
                            self.ledger.mirror_task_stop(row['local_child_id'],event_key='deadline:'+row['task_id'],
                                                        kind='timed_out',reason='business_deadline')
                        stop=self.ledger.task_stop(row['local_child_id'])
                        if stop and stop['stop_state']=='stop_pending':
                            self.shared_ledger.note_unknown_deadline_dispatch(row['task_id'],
                                source_app_id=self.endpoint.app_id,local_child_id=row['local_child_id'])
                elif reason in {"ack_not_observed", "stale_attention_inactive", "stale_pending_inactive"}:
                    child_row = self.ledger.db.execute(
                        """SELECT c.child, c.parent, c.worker, c.terminal, b.root, b.scope
                           FROM children c JOIN batches b ON b.parent=c.parent AND b.generation=c.generation
                           WHERE c.child=?""",
                        (row["local_child_id"],),
                    ).fetchone()
                    if child_row is not None and child_row["terminal"] is None:
                        peer_label = row.get("to_agent") or child_row["worker"]
                        notice_msg = (
                            f"已 @{peer_label}，但等待超时仍未收到对方的确认回执或有效回复"
                            "（可能原因：对方当前离线、未开启机器人互聊权限，或对方尚未将本节点加入信任协作白名单）。"
                        )
                        env = Envelope(
                            f"timeout_{row['task_id']}",
                            child_row["child"],
                            child_row["parent"],
                            child_row["root"],
                            "failed",
                            child_row["worker"],
                            self.endpoint.agent,
                            self.endpoint.agent,
                            notice_msg,
                        )
                        self.ledger.accept(child_row["scope"], f"ack-timeout:{row['task_id']}", env)
            except Exception:
                pass

    def tick(self):
        with self._tick_lock:
            if self._closed:
                return
            try:
                self.task_control.reconcile_source_fences()
                self._sweep_shared_timeouts()
                self.task_control.apply_local_deadlines()
                self.task_control.apply_shared_stops()
                self.task_control.poll_local_stops()
                self._flush_stop_request()
                self._reconcile_peer_execution_blocks()
                if self.target_queue is not None:
                    self.target_queue.reconcile_enrollments()
                self._tick()
            finally:
                if self.feedback_pump is not None:
                    self.feedback_pump.kick()

    def _flush_stop_request(self):
        """Cancellation notices use an exact durable control channel, once."""
        shared=self.shared_ledger
        if shared is None or self._closed:
            return None
        try:
            row=shared.claim_stop_delivery(source_app_id=self.endpoint.app_id)
        except Exception:
            return None
        if not row: return None
        alias=next((a for a,app in self.endpoint.app_bindings.items() if app==row['to_bot']),None)
        if alias is None or alias not in self.endpoint.bindings:
            shared.finish_stop_delivery(row['task_id'],event_key=row['event_key'],message_id=None)
            return None
        request=Outgoing(self.endpoint.app_id,row['chat_id'],self.endpoint.bindings[alias],
            str(uuid5(NAMESPACE_URL,'stop:'+row['event_key']+':'+row['task_id'])),
            build_human_reply_post(('已到业务截止时间，停止任务' if row['terminal_reason']=='business_deadline' else '取消任务')+row['task_id']+'。请停止原任务及其后续工作，确认停止后回报。',
                mention_user_id=self.endpoint.bindings[alias]),reply_to_message_id=row['dispatch_message_id'])
        @contextmanager
        def control_guard():
            with self.root_control.gate(shared_root_id=row['root_id'],chat_id=row['chat_id']):
                with shared._lock:
                    saved=shared.db.execute("""SELECT d.state,d.event_key,t.from_bot,t.to_bot,t.chat_id,t.dispatch_message_id
                        FROM shared_stop_deliveries d JOIN shared_tasks t USING(task_id) WHERE d.task_id=?""",(row['task_id'],)).fetchone()
                    if (not saved or saved['state']!='sending' or saved['event_key']!=row['event_key']
                            or saved['from_bot']!=self.endpoint.app_id or saved['to_bot']!=row['to_bot']
                            or saved['chat_id']!=row['chat_id'] or saved['dispatch_message_id']!=row['dispatch_message_id']):
                        raise RuntimeError('stop control binding unverified')
                yield
        from .transport import send_guarded
        with self.root_control.gate(shared_root_id=row['root_id'],chat_id=row['chat_id']):
            try:
                mid=send_guarded(self.sender,request,write_guard=control_guard)
                shared.finish_stop_delivery(row['task_id'],event_key=row['event_key'],message_id=mid)
                return mid
            except Exception:
                shared.finish_stop_delivery(row['task_id'],event_key=row['event_key'],message_id=None)
                return None

    def _tick(self):
        with self._tick_lock:
            if self._closed:
                return
            self._futures = {task: f for task, f in self._futures.items() if not f.done()}
            self._active_threads = {task: key for task, key in self._active_threads.items() if task in self._futures}
            self._residents = {task: thread for task, thread in self._residents.items() if thread.is_alive()}
            busy_threads = set(self._active_threads.values())
            if self.target_queue is not None:
                try:
                    self.target_queue.dispatch_one()
                except Exception as exc:
                    logger.error('queue send requires reconciliation (%s)',type(exc).__name__)
            # Flush while models wait inside bounded collab_results calls.
            try:
                self.coordinator.flush_one(self.sender)
            except Exception as exc:
                logger.error("send requires reconciliation (%s)", type(exc).__name__)
            root = self.ledger.claim_root_send()
            if root:
                try:
                    from .transport import send_guarded
                    task = root['task']
                    link = self.execution_gate.link_for(task)
                    with self.execution_gate.root_guard(link):
                        mid = send_guarded(self.sender, root['request'], write_guard=lambda:self.execution_gate.write_guard(
                            task, attempt=None, generation=None, purpose='result_send'))
                        self.ledger.finish_root_send(task, mid)
                except Exception as exc:
                    self.ledger.unknown_root_send(root["task"])
                    logger.error("root send requires reconciliation (%s)", type(exc).__name__)
            if self._quiescing:
                return  # Keep reconciliation/RPC alive, without submitting to a drained pool.
            # Nested tasks may call back into this endpoint while their parent
            # model is waiting. Keep independent worker slots for those tasks.
            for job in self.ledger.jobs():
                task = job["task"]
                if task in self._futures:
                    continue  # A saved checkpoint is not permission to overlap native cleanup.
                channel = self.ledger.root_channel(task)
                thread_key = channel.get("thread_key") if channel else None
                if thread_key and thread_key in busy_threads:
                    continue
                if job["state"] == "pending":
                    if not self.execution_gate.still_allowed(task, attempt=None, generation=None):
                        continue
                    attempt = uuid4().hex
                    permit = self.run_permits.try_acquire(task, attempt, 0)
                    if permit is None:
                        continue
                    if self.ledger.claim_job(task, attempt):
                        self._futures[task] = self._launch_resident(task, attempt, permit)
                        if thread_key:
                            self._active_threads[task] = thread_key
                        return
                    self.run_permits.release(permit)
                if job["state"] == "waiting":
                    if not self.execution_gate.still_allowed(task, attempt=None, generation=None):
                        continue
                    ready = [b for b in self.ledger.task_batches(task) if b["state"] == "ready"]
                    if ready:
                        attempt = self.ledger.execution(task)["attempt"]
                        permit = self.run_permits.try_acquire(task, attempt, ready[0]["generation"])
                        if permit is None:
                            continue
                        if not self.ledger.claim_job_resume(task):
                            self.run_permits.release(permit)
                            continue
                        self._futures[task] = self._launch_resident(task, attempt, permit, ready[0]["generation"])
                        if thread_key:
                            self._active_threads[task] = thread_key
                        return
                if job["state"] == "bound" and self.ledger.execution(task)["state"] == "completed":
                    self._finish(task)

    def _launch_resident(self, task, attempt, permit, resume_generation=None):
        future = Future()
        with self._permit_lock:
            self._permits[task] = permit
        def execute():
            future.set_running_or_notify_cancel()
            error = None
            try:
                result = self._execute(task, attempt, resume_generation)
            except BaseException as exc:
                error = exc
            finally:
                self.approval_recovery.wait_for_retained_processes(task, attempt)
                with self._permit_lock:
                    held = self._permits.pop(task, None)
                    if held is not None:
                        self.run_permits.release(held)
            if error is None:
                future.set_result(result)
            else:
                future.set_exception(error)
        thread = Thread(target=execute, name='collab-resident-' + task[:8], daemon=True)
        self._residents[task] = thread
        thread.start()
        return future

    def release_for_approval(self, wait):
        if not self.approval_recovery.wait_is_paused(wait):
            return False
        with self._permit_lock:
            permit = self._permits.get(wait.task)
            if permit is None or (permit.attempt, permit.generation) != (wait.attempt, wait.generation):
                return False
            if not self.run_permits.release(permit):
                return False
            self._permits.pop(wait.task, None)
            return True

    def reacquire_for_approval(self, wait, *, cancel_event):
        if not self.approval_recovery.wait_is_paused(wait):
            return None
        permit = self.run_permits.reacquire(wait.task, wait.attempt, wait.generation, cancel_event=cancel_event)
        if permit is not None:
            with self._permit_lock:
                self._permits[wait.task] = permit
        return permit

    def release_for_owner_obstacle(self, task_id, *, attempt, session, process_key, generation):
        if not self.approval_recovery.obstacle_is_paused(task_id, attempt=attempt, session=session,
                process_key=process_key, generation=generation):
            return False
        with self._permit_lock:
            permit = self._permits.get(task_id)
            if permit is None or (permit.attempt, permit.generation) != (attempt, generation):
                return False
            if not self.run_permits.release(permit):
                return False
            self._permits.pop(task_id, None)
            return True

    def close(self):
        safety = getattr(self.engine, 'has_unsafe_native_execution', None)
        with self._tick_lock:
            if self._closed:
                return
            if safety is not None and safety():
                raise RuntimeError('native execution or approval is still pending; runtime ownership retained')
            self._quiescing = True
            residents = list(self._residents.values())
        # A running adapter may only discover an unsafe original request when
        # its turn returns. Drain/check without holding the scheduling lock.
        if safety is not None:
            for thread in residents:
                if thread is current_thread():
                    continue
                while thread.is_alive():
                    thread.join(.05)
                    if safety():
                        thread.join(.25)
                        raise RuntimeError('native execution or approval is still pending; runtime ownership retained')
            if safety():
                raise RuntimeError('native execution or approval is still pending; runtime ownership retained')
        with self._tick_lock:
            self._closed = True
        self.run_permits.close()
        self.approval_recovery.close()
        self.engine.close()
        deadline = time.monotonic() + 3
        for thread in residents:
            if thread is not current_thread():
                thread.join(max(0, deadline - time.monotonic()))
                if thread.is_alive():
                    with self._tick_lock:
                        self._closed = False
                    raise RuntimeError('resident still closing; runtime ownership retained')
        if safety is not None and safety():
            with self._tick_lock:
                self._closed = False
            raise RuntimeError('native execution or approval is still pending; runtime ownership retained')
        if self.rpc:
            self.rpc.close()
        if self.feedback_pump is not None:
            self.feedback_pump.close()
        if getattr(self, "_owns_shared_ledger", False) and self.shared_ledger is not None:
            self.shared_ledger.close()
        with self._tick_lock:
            self.ledger.db.close()
            self._lease.close()
            self._closed = True
