"""Host-owned durable queue handoff; transactions end before actual sender I/O."""
from contextlib import contextmanager
from dataclasses import asdict, replace
import json
import sqlite3
import time
from uuid import uuid4

from .execution_gate import TaskNotExecutable
from .ledger import LedgerError
from .protocol import Envelope, ProtocolError
from .shared_ledger import DispatchLease, generate_short_task_id
from .task_control import TaskLink
from .transport import prepare_natural, send_guarded


class TargetQueue:
    def __init__(self, runtime):
        self.runtime=runtime
        self.ledger=runtime.ledger
        self.shared=runtime.shared_ledger
        self.clock=time.time

    def _parent_link(self, context, chat):
        link=self.ledger.task_link(context.task)
        if link: return link
        peer_link=self.ledger.peer_link(context.task)
        if peer_link and peer_link.get('shared_task_id'):
            raise LedgerError('verified peer TaskLink required')
        channel=self.ledger.root_channel(context.root)
        source_message=(channel or {}).get('source_message_id')
        if source_message is None:
            job=self.ledger.job(context.task,context.session)
            env=Envelope(**json.loads(job['payload']))
            with self.ledger._lock:
                source=self.ledger.db.execute('SELECT message FROM receipts WHERE scope=? AND event=? AND payload=? ORDER BY rowid LIMIT 1',
                    (job['scope'],env.event_id,job['payload'])).fetchone()
            source_message=source['message'] if source else 'local:'+context.root
        link=TaskLink(context.task,self.runtime.endpoint.app_id,chat,context.root,context.root,
            None,None,self.runtime.endpoint.app_id,source_message)
        self.ledger.put_task_link(link)
        return link

    def _local_business_deadline(self, parent):
        """Read only accepted human provenance on this task's local ancestor path."""
        from .task_lifecycle import BusinessDeadline
        link=self.runtime.execution_gate.link_for(parent)
        store=self.runtime.approval_recovery.store
        with self.ledger._lock:
            ancestors=[]
            current=parent
            while current:
                if current in ancestors:
                    raise LedgerError('local deadline ancestor cycle')
                ancestors.append(current)
                relation=self.ledger.db.execute('SELECT parent FROM children WHERE child=?',(current,)).fetchone()
                if relation:
                    current=relation['parent']
                    continue
                job=self.ledger.db.execute('SELECT scope,payload FROM jobs WHERE task=?',(current,)).fetchone()
                expected_scope=self.runtime._scope_for_channel(
                    link.chat_id,
                    (self.ledger.root_channel(link.local_root_id) or {}).get('chat_type', 'group'),
                )
                if not job or job['scope']!=expected_scope:
                    raise LedgerError('local deadline ancestor scope unproven')
                assignment=json.loads(job['payload'])
                if assignment['root_task_id']!=link.local_root_id:
                    raise LedgerError('local deadline ancestor root unproven')
                candidate=assignment['parent_task_id']
                # A received peer's foreign parent is not a local ancestor proof.
                current=candidate if candidate and self.ledger.local_root_for(candidate)==link.local_root_id else None
            if link.local_root_id not in ancestors:
                ancestors.append(link.local_root_id)
            selected=None
            for ancestor in ancestors:
                guard=store._guard(ancestor)
                source=store._deadline_source(guard)
                if source is None:
                    continue
                if (guard['app_id'],guard['root_id'],source['app_id'],source['chat_id'],source['root_id']) != (
                        link.app_id,link.local_root_id,link.app_id,link.chat_id,link.local_root_id):
                    raise LedgerError('local deadline source scope unproven')
                value=BusinessDeadline(guard['business_deadline'],source['app_id'],source['user_id'],source['message_id'])
                if selected is None or value.at < selected.at:
                    selected=value
            return selected

    def _sync_record_deadline(self, record, binding):
        value=self._local_business_deadline(record['parent'])
        if value is not None:
            # The local authenticated commit and shared propagation are separate
            # commits under the same original root. Shared preserves earlier source.
            self.shared.set_business_deadline(binding[3]['task_id'],value)

    def propagate_local_deadline(self, task):
        """Host-only tightening on a proved local subtree, including leased children."""
        link=self.runtime.execution_gate.link_for(task)
        with self.runtime.execution_gate.root_guard(link):
            with self.ledger._lock:
                subjects=set(self.ledger.local_subtree(task,root_id=link.local_root_id,
                    scope=f'{link.app_id}:{link.chat_id}'))
                records=[dict(row) for row in self.ledger.db.execute('SELECT * FROM dispatch_enrollments')
                    if row['local_child_id'] in subjects]
            for record in records:
                binding=self._binding(record)
                if binding is None:
                    continue  # Never repair identity by trusting shared orphan text.
                if (binding[0].shared_root_id,binding[0].chat_id)!=(link.shared_root_id,link.chat_id):
                    raise LedgerError('local deadline shared root mismatch')
                self._sync_record_deadline(record,binding)

    def enroll(self, context, tasks, *, in_thread: bool = False):
        runtime=self.runtime; tools=runtime.tools
        assignment=tools._bound(context)
        if hasattr(self.ledger, 'task_dispatch_restriction'):
            restricted = self.ledger.task_dispatch_restriction(context.task)
            if restricted:
                raise ValueError(f'collab_dispatch disabled for this task ({restricted}); return your answer directly')
        chat=self.ledger.job(context.task,context.session)['scope'].split(':',1)[1]
        thread_anchor = None
        is_threaded_task = (
            hasattr(self.ledger, "is_task_threaded")
            and (self.ledger.is_task_threaded(context.root) or self.ledger.is_task_threaded(context.task))
        )
        auto_multi_thread = bool(len(tasks) >= 2 and getattr(runtime.coordinator, "quiet_protocol", False))
        if in_thread or is_threaded_task or auto_multi_thread:
            root_ch = self.ledger.root_channel(context.root) if hasattr(self.ledger, 'root_channel') else None
            task_ch = self.ledger.root_channel(context.task) if hasattr(self.ledger, 'root_channel') else None
            anchor = (root_ch or {}).get('source_message_id') or (task_ch or {}).get('source_message_id')
            if isinstance(anchor, str) and anchor.strip() and not anchor.startswith('local:'):
                thread_anchor = anchor.strip()
        # Complete all intent validation before any shared preparation.
        prepared=[]
        for item in tasks:
            if not isinstance(item,dict) or set(item)!={'agent','body'}:
                raise ValueError('each task needs one agent and text body')
            if item['agent'] not in runtime.endpoint.app_bindings:
                bound_peers = [a for a in runtime.endpoint.app_bindings if a != context.agent]
                bound_hint = f"当前已绑定成员：{', '.join(bound_peers)}。" if bound_peers else "当前尚未绑定任何其他协作成员。"
                raise ProtocolError(
                    f"target agent '{item['agent']}' has no host-provisioned global app_id (binding_app_ids); "
                    f"{bound_hint}请提醒用户在私聊或群里发送 /agents 勾选绑定该协作成员后再试。"
                )
            if assignment.parent_task_id and item['agent']==assignment.from_agent:
                raise ValueError('cannot collab_dispatch back to direct requester; return your answer directly')
            channel=self.ledger.root_channel(context.task)
            thread=(channel or {}).get('thread_key') or ''
            if thread.startswith('peer:') and thread.rsplit(':',1)[-1]==item['agent']:
                raise ValueError('cannot collab_dispatch back to requesting peer; return your answer directly')
            if not self.ledger.is_agent_in_chat(item['agent'],chat):
                raise ProtocolError(
                    f"target agent '{item['agent']}' is not confirmed in this group; "
                    "请提醒用户先将该机器人拉入本群，再在私聊或群里发送 /agents 勾选启用。"
                )
            env=Envelope(str(uuid4()),str(uuid4()),context.task,context.root,'dispatch',context.agent,item['agent'],context.agent,item['body'])
            short=generate_short_task_id()
            request=prepare_natural(
                runtime.endpoint,
                env,
                chat_id=chat,
                self_display_name=runtime.coordinator.bot_name,
                short_task_id=short,
                reply_to_message_id=thread_anchor,
                reply_in_thread=bool(thread_anchor),
                quiet_protocol=bool(getattr(runtime.coordinator, "quiet_protocol", False)),
            )
            prepared.append((env,request,short))
        parent=self._parent_link(context,chat)
        deadline=self._local_business_deadline(context.task)
        created=[]
        try:
            for env,request,short in prepared:
                self.shared.enqueue_dispatch(root_id=parent.shared_root_id,parent_task_id=parent.shared_task_id,
                    chat_id=chat,from_bot=runtime.endpoint.app_id,to_bot=runtime.endpoint.app_bindings[env.to_agent],
                    from_agent=context.agent,to_agent=env.to_agent,local_child_id=env.task_id,dispatch_event_id=env.event_id,
                    brief_ref=env.body[:240],max_hops=16,max_depth=5,task_id=short,business_deadline=deadline,now=self.clock())
                created.append(short)
            with self.ledger.transaction():
                tools._bound(context)
                generation=runtime.coordinator.begin(context.task,context.session,context.root)
                for env,request,short in prepared:
                    self.ledger.enroll_queued_child(context.task,generation,env,request,shared_task_id=short)
                    self.ledger.put_task_link(TaskLink(env.task_id,runtime.endpoint.app_id,chat,context.root,
                        parent.shared_root_id,short,parent.shared_task_id,runtime.endpoint.app_id,parent.source_message_id))
                runtime.coordinator.seal(context.task,generation)
        except BaseException:
            for task in created:
                self.shared.cancel(task)
            raise
        # Cross-store facts are sequential, never a transaction across SQLite files.
        for env,request,short in prepared:
            try:
                marked=self.shared.mark_enrolled(short,source_app_id=runtime.endpoint.app_id,local_child_id=env.task_id,
                    parent_local_task_id=context.task,generation=generation)
            except sqlite3.Error:
                marked=False  # The committed local batch remains a durable wait.
            if marked:
                with self.ledger.transaction():
                    self.ledger.db.execute("UPDATE dispatch_enrollments SET state='enrolled' WHERE local_child_id=? AND state='prepared'",(env.task_id,))
        return {'task_id':context.task,'generation':generation,'state':'waiting',
            'children':[{'task_id':env.task_id,'agent':env.to_agent,'short_task_id':short,'state':'queued'} for env,_,short in prepared]}

    def _binding(self, record):
        """Verify committed local producer facts, never rebuild a task from shared text."""
        child=record['local_child_id']
        link=self.ledger.task_link(child)
        if not link: return None
        with self.ledger._lock:
            send=self.ledger.db.execute('SELECT * FROM sends WHERE event=?',(record['event_id'],)).fetchone()
            relation=self.ledger.db.execute('SELECT * FROM children WHERE child=?',(child,)).fetchone()
            batch=self.ledger.db.execute('SELECT * FROM batches WHERE parent=? AND generation=?',
                (record['parent'],record['generation'])).fetchone()
            job=self.ledger.db.execute('SELECT * FROM jobs WHERE task=?',(record['parent'],)).fetchone()
            if not send or not relation or not batch or not job: return None
            env=Envelope(**json.loads(send['envelope']))
            request=self.ledger._outgoing_view(send)['request']
            if (env.task_id,env.parent_task_id,env.event_id,env.root_task_id,relation['parent'],relation['generation']) != (
                    child,record['parent'],record['event_id'],batch['root'],record['parent'],record['generation']): return None
            if (link.app_id,link.chat_id,link.local_root_id,link.shared_task_id) != (
                    request.app_id,request.chat_id,batch['root'],record['shared_task_id']): return None
            if (job['session'],job['scope'])!=(batch['session'],batch['scope']) or batch['scope']!=f'{request.app_id}:{request.chat_id}': return None
        row=self.shared.get(record['shared_task_id'])
        if not row or (row['root_id'],row['parent_task_id'],row['chat_id'],row['from_bot'],row['to_bot'],row['local_child_id'],row['dispatch_event_id']) != (
                link.shared_root_id,link.shared_parent_task_id,link.chat_id,link.app_id,
                self.runtime.endpoint.app_bindings.get(env.to_agent),child,env.event_id): return None
        return link,dict(send),dict(batch),row

    def _host_execution(self, record):
        runtime=self.runtime
        with self.ledger._lock:
            execution=self.ledger.execution(record['parent'])
            job=self.ledger.job(record['parent'])
            if not execution or execution['attempt']!=record['parent_attempt'] or job['state'] not in {'bound','waiting'}:
                return None
            permit=runtime._permits.get(record['parent'])
            if permit and permit.attempt==execution['attempt']:
                return execution['attempt'],permit.generation
            wait=self.ledger.peer_wait(record['parent'])
            if wait and wait['attempt']==execution['attempt'] and wait['session']==job['session']:
                return execution['attempt'],wait['generation']


    def _block(self, child, reason):
        with self.ledger.transaction():
            self.ledger.db.execute("UPDATE dispatch_enrollments SET state='blocked',evidence_code=? WHERE local_child_id=?",(reason,child))

    def reconcile_enrollments(self):
        repaired=[]
        with self.ledger._lock:
            # Revocation ends execution eligibility, not the durable obligation
            # to propagate an already accepted human deadline after shared busy.
            records=[dict(r) for r in self.ledger.db.execute('SELECT * FROM dispatch_enrollments ORDER BY rowid')]
        known={r['shared_task_id'] for r in records}
        for record in records:
            recovery_only=record['state'] not in {'prepared','enrolled'}
            link=self.ledger.task_link(record['local_child_id'])
            if link is None:
                if recovery_only: continue
                self._block(record['local_child_id'],'enrollment_conflict');continue
            if recovery_only:
                parent=self.ledger.task_link(record['parent'])
                if not parent or link.app_id!=self.runtime.endpoint.app_id or (
                        parent.app_id,parent.chat_id,parent.local_root_id,parent.shared_root_id,parent.shared_task_id)!=(
                        link.app_id,link.chat_id,link.local_root_id,link.shared_root_id,link.shared_parent_task_id):
                    continue
            with self.runtime.execution_gate.root_guard(link):
                binding=self._binding(record)
                if not binding:
                    if recovery_only: continue
                    self._block(record['local_child_id'],'enrollment_conflict');continue
                if recovery_only:
                    with self.shared._lock:
                        enrolled=self.shared.db.execute('SELECT * FROM shared_dispatch_enrollments WHERE task_id=?',
                            (record['shared_task_id'],)).fetchone()
                    if not enrolled or (enrolled['source_app_id'],enrolled['local_child_id'],enrolled['parent_local_task_id'],enrolled['generation'])!=(
                            link.app_id,record['local_child_id'],record['parent'],record['generation']):
                        continue
                with self.runtime.approval_recovery.store._task_gate(record['parent']):
                    self._sync_record_deadline(record,binding)
                if recovery_only:
                    continue  # Never re-enroll, bind receipts, lease, or enable sends.
                _,send,_,row=binding
                if self.ledger.is_task_stopped(record['parent']) or row['status'] in {'cancelled','timed_out'}:
                    with self.ledger.transaction():
                        self.ledger.db.execute("UPDATE dispatch_enrollments SET state='revoked',evidence_code='parent_stopped' WHERE local_child_id=?",(record['local_child_id'],))
                    continue
                if record['state']=='prepared' and self.shared.mark_enrolled(record['shared_task_id'],source_app_id=self.runtime.endpoint.app_id,
                        local_child_id=record['local_child_id'],parent_local_task_id=record['parent'],generation=record['generation']):
                    with self.ledger.transaction():
                        self.ledger.db.execute("UPDATE dispatch_enrollments SET state='enrolled' WHERE local_child_id=?",(record['local_child_id'],))
                    repaired.append(record['local_child_id'])
                if record['lease_json']:
                    lease=DispatchLease(**json.loads(record['lease_json']))
                    current=self.shared.lease(lease.task_id)
                    if send['state']=='sent' and current and current['state']=='sending':
                        if lease.owner_instance==self.runtime.owner_instance:
                            bound=self.shared.finish_dispatch_send(lease,message_id=send['message'])
                        else:
                            bound=self.shared._recover_dispatch_receipt(lease,owner_instance=self.runtime.owner_instance,message_id=send['message'])
                            if bound:
                                lease=replace(lease,owner_instance=self.runtime.owner_instance)
                                with self.ledger.transaction():
                                    self.ledger.db.execute('UPDATE dispatch_enrollments SET lease_json=? WHERE local_child_id=?',
                                        (json.dumps(asdict(lease),sort_keys=True),record['local_child_id']))
                        if bound: repaired.append(record['local_child_id'])
                    elif send['state']=='unknown' and current and current['state']=='sending':
                        self.shared.unknown_dispatch_send(lease,evidence_code='source_send_unknown')
                    elif current and current['state']=='acquired' and lease.owner_instance!=self.runtime.owner_instance:
                        self._block(record['local_child_id'],'previous_owner_acquired')
        with self.shared._lock:
            orphans=[dict(r) for r in self.shared.db.execute("SELECT * FROM shared_dispatch_enrollments WHERE source_app_id=? AND state IN ('prepared','enrolled')",
                (self.runtime.endpoint.app_id,)) if r['task_id'] not in known]
        for orphan in orphans:
            row=self.shared.get(orphan['task_id'])
            if not row: continue
            with self.runtime.root_control.gate(shared_root_id=row['root_id'],chat_id=row['chat_id']):
                # Preparation can be live on an engine thread. Recheck after its
                # original root guard releases, never condemn its pre-commit window.
                if self.ledger.dispatch_enrollment(orphan['local_child_id']) is not None: continue
                with self.shared._lock:
                    self.shared._begin()
                    try:
                        self.shared.db.execute("UPDATE shared_dispatch_enrollments SET state='blocked',evidence_code='local_enrollment_missing' WHERE task_id=? AND state IN ('prepared','enrolled')",(orphan['task_id'],))
                        self.shared.db.execute('COMMIT')
                    except BaseException:
                        self.shared.db.execute('ROLLBACK');raise
        return tuple(repaired)

    def _defer_unwritten(self, lease, record, child, event):
        """An actual guard that never yielded cannot have authorized sender bytes."""
        link=self.ledger.task_link(child)
        with self.runtime.execution_gate.root_guard(link):
            if not self.shared._defer_before_first_byte(lease):
                return
            with self.ledger.transaction():
                state='cancelled' if self.ledger.is_task_stopped(child) or self.ledger.is_task_stopped(record['parent']) else 'queued'
                self.ledger.db.execute("UPDATE sends SET state=? WHERE event=? AND state IN ('pending','sending','queued')",(state,event))
                self.ledger.db.execute("UPDATE dispatch_enrollments SET lease_json=NULL,evidence_code='writer_not_started' WHERE local_child_id=?",(child,))

    def dispatch_one(self):
        runtime=self.runtime
        # Missing original execution proof defers only that candidate before claim.
        with self.ledger._lock:
            records=[dict(r) for r in self.ledger.db.execute("SELECT * FROM dispatch_enrollments WHERE state='enrolled' AND lease_json IS NULL")]
        eligible={}
        for record in records:
            row=self.shared.get(record['shared_task_id'])
            if row is None or row['status']!='queued':
                continue
            proof=self._host_execution(record)
            if proof is None:
                continue  # Only this item defers; it remains the target's FIFO head.
            try:
                with runtime.execution_gate.write_guard(record['parent'],attempt=proof[0],generation=proof[1],purpose='dispatch_send'):
                    if self._host_execution(record)==proof and self._binding(record) is not None:
                        eligible[record['shared_task_id']]=(record,proof)
            except TaskNotExecutable:
                continue
        if not eligible:
            return None
        # This private filter is derived solely from current host/local facts.
        # Shared selection still compares against every globally enrolled head,
        # including ineligible roots, before atomically acquiring the exact lease.
        lease=self.shared._claim_queued(source_app_id=runtime.endpoint.app_id,owner_instance=runtime.owner_instance,
            now=self.clock(),eligible_task_ids=frozenset(eligible))
        if lease is None: return None
        child=self.shared.local_child_for_lease(lease)
        record=self.ledger.dispatch_enrollment(child) if child else None
        if not record or record['shared_task_id']!=lease.task_id or not self._binding(record):
            if child: self._block(child,'enrollment_conflict')
            return None
        proof=eligible.get(lease.task_id,(None,None))[1]
        if proof is None: return None
        event=record['event_id'];started=False;writer_authorized=False
        @contextmanager
        def guard():
            nonlocal writer_authorized
            with runtime.execution_gate.write_guard(record['parent'],attempt=proof[0],generation=proof[1],purpose='dispatch_send'):
                if self._host_execution(record)!=proof or not self._binding(record):
                    raise TaskNotExecutable('queue_execution_binding_changed')
                current=self.shared.lease(lease.task_id)
                if current is None or any(current[k]!=v for k,v in asdict(lease).items()) or current['state']!='sending':
                    raise TaskNotExecutable('queue_lease_changed')
                child_link=self.ledger.task_link(child)
                with runtime.execution_gate.root_guard(child_link):
                    reason=runtime.root_control.check(child_link)
                    if reason:
                        raise TaskNotExecutable(reason)
                    self.shared.authorize_dispatch_write(child_link,event_id=event)
                    writer_authorized=True
                    yield
        try:
            with runtime.execution_gate.write_guard(record['parent'],attempt=proof[0],generation=proof[1],purpose='dispatch_send'):
                if self._host_execution(record)!=proof:
                    raise TaskNotExecutable('queue_execution_binding_changed')
                if not self._binding(record):
                    self._block(child,'enrollment_conflict')
                    return None
                if not self.ledger.release_queued_send(child,lease=lease): return None
                item=self.ledger.claim_queued_outgoing(child,lease=lease)
                if item is None or not self.shared.begin_dispatch_send(lease): return None
                started=True
                message_id=send_guarded(runtime.sender,item['request'],write_guard=guard)
                self.ledger.finish_send(event,message_id)
                if not self.shared.finish_dispatch_send(lease,message_id=message_id):
                    with self.ledger.transaction():
                        self.ledger.db.execute("UPDATE dispatch_enrollments SET evidence_code='shared_receipt_bind_failed' WHERE local_child_id=?",(child,))
                return message_id
        except TaskNotExecutable:
            if not writer_authorized:
                self._defer_unwritten(lease,record,child,event)
                return None
            if started:
                self.ledger.unknown_send(event)
                self.shared.unknown_dispatch_send(lease,evidence_code='writer_binding_changed')
            return None
        except BaseException:
            if started and not writer_authorized:
                # begin_dispatch_send is a durable reservation. The later actual
                # sender guard may still refuse its SQL authorization before I/O.
                self._defer_unwritten(lease,record,child,event)
            if not started and not writer_authorized:
                # Claiming the local outbox is not evidence of network I/O.
                # Retain the acquired lease and block this source fact, without
                # inventing an unknown send or allowing another sender to retry.
                with self.ledger.transaction():
                    self.ledger.db.execute("UPDATE sends SET state='queued' WHERE event=? AND state='sending'",(event,))
                    self.ledger.db.execute("UPDATE dispatch_enrollments SET state='blocked',evidence_code='shared_start_proof_failed' WHERE local_child_id=?",(child,))
            if writer_authorized:
                # A real local receipt is stronger than a failed shared bind.
                item=next((s for s in self.ledger.outgoing() if s['event_id']==event),None)
                if item and item['state']=='sent':
                    with self.ledger.transaction():
                        self.ledger.db.execute("UPDATE dispatch_enrollments SET evidence_code='shared_receipt_bind_failed' WHERE local_child_id=?",(child,))
                else:
                    self.ledger.unknown_send(event)
                    self.shared.unknown_dispatch_send(lease,evidence_code='network_unknown')
            raise
