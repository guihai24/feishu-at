"""Host-only owner-scoped observations. No reader grants or releases execution."""
from dataclasses import dataclass
from datetime import datetime
import math
import re
from zoneinfo import ZoneInfo


@dataclass(frozen=True)
class TaskStatus:
    task_id: str
    short_task_id: str | None
    state: str
    waiting_for: tuple[str, ...]
    last_confirmed_event: str | None
    last_confirmed_at: float | None
    approval_operations: tuple[str, ...]
    recovery_reason: str | None
    queue_ahead: int | None
    stop_state: str | None
    business_deadline: float | None
    health_state: str
    health_reason: str


def _reason(value):
    # Durable reason codes are useful; free-form engine/model/private text is not.
    return value if isinstance(value, str) and re.fullmatch(r'[a-z][a-z0-9_]{0,95}', value) else None


def _name(value):
    return 'Muse' if value == 'muse' else value if isinstance(value, str) and re.fullmatch(r'[\w .-]{1,64}', value) else '目标'


def _at(value):
    return float(value) if isinstance(value, (float, int)) and math.isfinite(value) else None


def deadline_label(at):
    return datetime.fromtimestamp(at, ZoneInfo('Asia/Shanghai')).strftime('%Y-%m-%d %H:%M:%S %Z')


class TaskStatusReader:
    def __init__(self, runtime):
        self.runtime = runtime
        self.ledger = runtime.ledger

    def _local_tasks(self, selected, app_id, chat_id):
        found = []
        with self.ledger._lock:
            for task in selected:
                link = self.ledger.task_link(task)
                if not link or (link.app_id, link.chat_id) != (app_id, chat_id):
                    continue
                root_link = self.ledger.task_link(link.local_root_id)
                if not root_link or (root_link.app_id,root_link.chat_id,root_link.shared_root_id) != (app_id,chat_id,link.shared_root_id):
                    continue
                root_channel = self.ledger.root_channel(link.local_root_id)
                if not root_channel or root_channel['source_message_id'] != root_link.source_message_id:
                    continue
                scope = self.ledger.job(link.local_root_id)['scope']
                allowed_chats = {chat_id}
                if root_channel.get('chat_type') == 'p2p':
                    allowed_chats.add(self.runtime.endpoint.chat_id)
                subtree = self.ledger.local_subtree(task,root_id=link.local_root_id,scope=scope)
                for child in (task, *(t for t in subtree if t!=task)):
                    item = self.ledger.task_link(child)
                    if (item and item.chat_id in allowed_chats
                            and (item.app_id,item.local_root_id,item.shared_root_id,item.source_app_id,item.source_message_id)
                            == (app_id,link.local_root_id,link.shared_root_id,root_link.source_app_id,root_link.source_message_id)
                            and child not in found):
                        found.append(child)
        return tuple(found)

    def approval_rows(self, tasks, *, app_id, chat_id, actor):
        """Only original owner-selected local operations may disclose their cards."""
        if not tasks:
            return []
        with self.ledger._lock:
            if not self.ledger.db.execute("SELECT 1 FROM sqlite_master WHERE name='approval_cards'").fetchone():
                return []
            placeholders = ','.join('?' for _ in tasks)
            rows = self.ledger.db.execute(f"""SELECT i.operation_key,i.task_id,c.title,c.disclosure,
                c.message_id,c.state,c.decided_at_ms,d.state AS delivery_state,d.evidence_code
                FROM approval_intents i JOIN approval_cards c USING(operation_key)
                LEFT JOIN approval_deliveries d USING(operation_key)
                WHERE i.app_id=? AND c.app_id=? AND i.origin_chat_id=? AND i.expected_user=?
                  AND c.expected_user=? AND i.task_id IN ({placeholders}) ORDER BY i.rowid""",
                (app_id,app_id,chat_id,actor,actor,*tasks)).fetchall()
            local_meta = {}
            for raw in rows:
                tid = raw['task_id']
                if tid not in local_meta:
                    local_meta[tid] = (
                        self.ledger.task_stop(tid),
                        self.runtime.approval_recovery.store._guard(tid),
                        self.ledger.task_link(tid),
                    )
        result=[]
        for raw in rows:
            row = dict(raw)
            stop, guard, link = local_meta[row['task_id']]
            term_kind, stop_state = self._resolve_terminal_fact(stop, guard, link)
            facts = self.runtime.approval_recovery.status(row['operation_key'])
            row['recovery_state'] = facts['recovery_state'] if facts else 'blocked'
            row['reason'] = (_reason(row['evidence_code']) if row['delivery_state'] != 'delivered' else None) or (_reason(facts['reason']) if facts else None)
            row['task_terminal_kind'] = term_kind
            row['task_stop_state'] = stop_state
            result.append(row)
        return result

    def _resolve_terminal_fact(self, stop, guard, link, shared_row=None):
        if stop and stop['terminal_kind'] in {'cancelled', 'timed_out'}:
            return stop['terminal_kind'], stop['stop_state']
        if guard and guard['state'] == 'terminal':
            reason = guard['terminal_reason'] or ''
            if reason == 'business_deadline':
                return 'timed_out', None
            if 'cancel' in reason or reason == 'operator_aborted':
                return 'cancelled', None
        srow = shared_row
        if srow is None and link and link.shared_task_id and self.runtime.shared_ledger is not None:
            with self.runtime.shared_ledger._lock:
                raw = self.runtime.shared_ledger.db.execute(
                    '''SELECT task_id,root_id,parent_task_id,chat_id,from_bot,local_child_id,status,
                       business_deadline,deadline_source_app,deadline_source_user,deadline_source_message,terminal_reason
                       FROM shared_tasks WHERE task_id=?''',
                    (link.shared_task_id,),
                ).fetchone()
            if raw:
                cand = dict(raw)
                if ((cand['root_id'], cand['chat_id'], cand['from_bot'], cand['local_child_id'], cand['parent_task_id'])
                        == (link.shared_root_id, link.chat_id, link.app_id, link.local_task_id, link.shared_parent_task_id)):
                    srow = cand
        if srow and srow['status'] == 'cancelled':
            return 'cancelled', self._shared_stop(srow)
        if srow and srow['status'] == 'timed_out':
            has_deadline = (
                srow['terminal_reason'] == 'business_deadline'
                or (
                    srow['business_deadline'] is not None
                    and all(srow[k] for k in ('deadline_source_app', 'deadline_source_user', 'deadline_source_message'))
                )
            )
            return ('timed_out' if has_deadline else 'legacy_timed_out'), self._shared_stop(srow)
        return None, None

    def card_approval_rows(self, *, app_id, chat_id, actor, task_ref=None, parent_message_id=None):
        """An original delivered card DM is a lookup, never new source authority."""
        if app_id != self.runtime.endpoint.app_id:
            return []
        with self.ledger._lock:
            if not self.ledger.db.execute("SELECT 1 FROM sqlite_master WHERE name='approval_cards'").fetchone():
                return []
            candidates = self.ledger.db.execute("""SELECT i.operation_key,i.origin_chat_id,i.task_id,i.root_id,c.message_id
                FROM approval_intents i JOIN approval_cards c USING(operation_key)
                JOIN approval_card_sends s USING(operation_key)
                WHERE i.provenance='host_v1' AND i.app_id=? AND c.app_id=? AND i.expected_user=?
                  AND c.expected_user=? AND c.chat_id=? AND s.state='delivered'
                  AND (s.message_id,s.card_chat_id)=(c.message_id,c.chat_id)
                ORDER BY i.rowid""",(app_id,app_id,actor,actor,chat_id)).fetchall()
        found = []
        for candidate in candidates:
            origin = candidate['origin_chat_id']
            selection = self.runtime.task_control.select_owned(app_id=app_id,chat_id=origin,actor=actor,
                task_ref=candidate['task_id'],parent_message_id=None,thread_key=None,include_terminal=True)
            tasks = self._local_tasks(selection,app_id,origin)
            if candidate['task_id'] not in tasks:
                continue
            link = self.ledger.task_link(candidate['task_id'])
            channel = self.ledger.root_channel(candidate['root_id'])
            if not link or link.local_root_id != candidate['root_id'] or not channel:
                continue
            if task_ref:
                requested = self.runtime.task_control.select_owned(app_id=app_id,chat_id=origin,actor=actor,
                    task_ref=task_ref,parent_message_id=None,thread_key=None,include_terminal=True)
                if candidate['task_id'] not in self._local_tasks(requested,app_id,origin):
                    continue
            if parent_message_id and parent_message_id != candidate['message_id']:
                # Reuse the authenticated source reference path. No arbitrary
                # message in another chat can become a card or owner reference.
                requested = self.runtime.task_control.select_owned(app_id=app_id,chat_id=origin,actor=actor,
                    task_ref=None,parent_message_id=parent_message_id,thread_key=None,include_terminal=True)
                if (parent_message_id != channel['source_message_id']
                        or candidate['task_id'] not in self._local_tasks(requested,app_id,origin)):
                    continue
            found.extend(row for row in self.approval_rows((candidate['task_id'],),app_id=app_id,
                chat_id=origin,actor=actor) if row['operation_key']==candidate['operation_key'])
        return found

    def owned(self, *, app_id, chat_id, actor, task_ref=None, parent_message_id=None, thread_key=None):
        selected = self.runtime.task_control.select_owned(app_id=app_id,chat_id=chat_id,actor=actor,
            task_ref=task_ref,parent_message_id=parent_message_id,thread_key=thread_key,include_terminal=True)
        tasks = self._local_tasks(selected,app_id,chat_id)
        approvals = self.approval_rows(tasks,app_id=app_id,chat_id=chat_id,actor=actor)
        local_rows = []
        shared_rows = {}
        with self.ledger._lock:
            for task in tasks:
                link = self.ledger.task_link(task)
                job = self.ledger.db.execute('SELECT state FROM jobs WHERE task=?',(task,)).fetchone()
                root = self.ledger.root(task)
                stop = self.ledger.task_stop(task)
                wait = self.ledger.approval_wait(task) if job else None
                peer = self.ledger.peer_wait(task) if job else None
                enrollment = self.ledger.dispatch_enrollment(task)
                blocks = self.ledger.db.execute('SELECT reason FROM execution_blocks WHERE task=? ORDER BY rowid DESC',(task,)).fetchall()
                guard = self.runtime.approval_recovery.store._guard(task)
                # Read the already authenticated guard source; terminal guards
                # retain the original deadline even after revocation.
                deadline = guard['business_deadline'] if guard and self.runtime.approval_recovery.store._deadline_source(guard) else None
                local_rows.append((task,link,dict(job) if job else {},root,stop,guard,wait,peer,enrollment,
                                   next((_reason(r['reason']) for r in blocks if _reason(r['reason'])),None),deadline))
        shared = self.runtime.shared_ledger
        if shared is not None:
            with shared._lock:
                # No result, progress body, brief or private approval data is read.
                columns = 'task_id,root_id,parent_task_id,chat_id,from_bot,to_bot,to_agent,local_child_id,dispatch_event_id,dispatch_message_id,reply_message_id,status,updated_at,created_at,business_deadline,deadline_source_app,deadline_source_user,deadline_source_message,terminal_reason,health_state,health_reason'
                for task,link,_,_,_,_,_,_,enrollment,_,_ in local_rows:
                    if not link.shared_task_id:
                        continue
                    raw = shared.db.execute('SELECT '+columns+' FROM shared_tasks WHERE task_id=?',(link.shared_task_id,)).fetchone()
                    if not raw:
                        continue
                    row = dict(raw)
                    if ((row['root_id'],row['chat_id'],row['from_bot'],row['local_child_id'],row['parent_task_id'])
                            != (link.shared_root_id,link.chat_id,app_id,task,link.shared_parent_task_id)):
                        continue
                    if enrollment and (enrollment['shared_task_id'],enrollment['event_id']) != (row['task_id'],row['dispatch_event_id']):
                        continue
                    shared_rows[row['task_id']] = row
                # Follow only proven parent/source edges within the original root/chat.
                frontier = list(shared_rows.values())
                while frontier:
                    parent = frontier.pop()
                    for raw in shared.db.execute('SELECT '+columns+' FROM shared_tasks WHERE parent_task_id=? AND root_id=? AND chat_id=? AND from_bot=?',
                            (parent['task_id'],parent['root_id'],parent['chat_id'],parent['to_bot'])).fetchall():
                        row = dict(raw)
                        if row['task_id'] not in shared_rows:
                            shared_rows[row['task_id']] = row
                            frontier.append(row)
        output = []
        for task,link,job,root,stop,guard,wait,peer,enrollment,reason,deadline in local_rows:
            row = shared_rows.get(link.shared_task_id)
            dispatch_obstacle = self._dispatch_obstacle(row)
            related = [a for a in approvals if a['task_id']==task]
            term_kind, _ = self._resolve_terminal_fact(stop, guard, link, shared_row=row)
            state = job.get('state','unknown')
            if stop:
                state = stop['terminal_kind']
            elif root and root['state'] == 'sent':
                state = 'delivered'
            elif row and row['status'] in {'cancelled','timed_out','done','failed'}:
                state = row['status']
            elif term_kind in {'cancelled', 'timed_out', 'legacy_timed_out'}:
                state = 'timed_out' if term_kind == 'legacy_timed_out' else term_kind
            elif job and state in {'blocked','unknown'} or enrollment and enrollment['state']=='blocked':
                state = 'blocked'
                reason = reason or _reason(enrollment['evidence_code'] if enrollment else None)
            elif dispatch_obstacle:
                state, reason = 'blocked', dispatch_obstacle
            elif related and any(a['state']=='pending' and not a.get('task_terminal_kind') for a in related):
                state = 'waiting_user'
            elif related and any(a['state'] in {'confirmed','declined'} and a['delivery_state']!='delivered' and not a.get('task_terminal_kind') for a in related):
                state = 'waiting_execution'
            elif row:
                state = {'queued':'queued','running':'peer_running','waiting_user':'waiting_user',
                         'blocked':'blocked'}.get(row['status'],'waiting_agent')
            elif peer and peer['state']=='waiting':
                state = 'waiting_agent'
            elif state in {'bound','starting'}:
                state = 'running'
            waiting = tuple(dict.fromkeys(_name(r['to_agent']) for r in shared_rows.values()
                if r['root_id']==link.shared_root_id and r['status'] not in {'done','failed','cancelled','timed_out'})) if peer else ()
            if row:
                waiting = (_name(row['to_agent']),)
            events = [(('已记录同意' if a['state']=='confirmed' else '已记录不同意'),a['decided_at_ms']/1000)
                      for a in related if a['state'] in {'confirmed','declined'} and a['decided_at_ms'] is not None]
            events.extend(self._events(row))
            if peer and not row:
                for dependency in shared_rows.values():
                    if dependency['root_id']==link.shared_root_id:
                        events.extend(self._events(dependency))
            last = max(events,key=lambda e:e[1]) if events else (None,None)
            operations = tuple(self._approval_text(a) for a in related)
            if not deadline and row and row['business_deadline'] is not None and all(row[k] for k in ('deadline_source_app','deadline_source_user','deadline_source_message')):
                at = _at(row['business_deadline'])
            else:
                at = _at(deadline)
            output.append(TaskStatus(task,link.shared_task_id,state,waiting,last[0],last[1],operations,reason,
                self._queue_ahead(row) if row and state=='queued' else None,
                stop['stop_state'] if stop else self._shared_stop(row),at,
                row['health_state'] if row else 'unknown',row['health_reason'] if row else 'unreported'))
        local_shared = {link.shared_task_id for _,link,*_ in local_rows}
        for row in shared_rows.values():
            if row['task_id'] in local_shared:
                continue
            last = max(self._events(row),key=lambda e:e[1],default=(None,None))
            dispatch_obstacle = self._dispatch_obstacle(row)
            state = 'blocked' if dispatch_obstacle else 'peer_running' if row['status']=='running' else row['status']
            output.append(TaskStatus(row['task_id'],row['task_id'],state,(_name(row['to_agent']),),
                last[0],last[1],(),dispatch_obstacle,self._queue_ahead(row) if row['status']=='queued' else None,
                self._shared_stop(row),_at(row['business_deadline']),row['health_state'],row['health_reason']))
        return tuple(output)

    def _events(self, row):
        if not row or self.runtime.shared_ledger is None:
            return []
        shared = self.runtime.shared_ledger
        with shared._lock:
            events = [
                ('接单已确认' if r['kind']=='ack' else '已确认阶段：'+r['kind'],r['created_at'])
                for r in shared.db.execute(
                    "SELECT kind,created_at FROM peer_progress WHERE task_id=? AND kind IS NOT NULL",
                    (row['task_id'],),
                )
                if _at(r['created_at']) is not None
            ]
        if row['reply_message_id'] and row['status'] in {'done','failed'} and _at(row['updated_at']) is not None:
            events.append(('真实结果已收到',row['updated_at']))
        return events

    def _dispatch_obstacle(self, row):
        if not row or row['status'] in {'done','failed','cancelled','timed_out'}:
            return None
        shared = self.runtime.shared_ledger
        with shared._lock:
            lease = shared.db.execute('SELECT state,evidence_code FROM shared_dispatch_leases WHERE task_id=?',(row['task_id'],)).fetchone()
        return (_reason(lease['evidence_code']) or 'dispatch_delivery_unknown') if lease and lease['state']=='unknown' else None

    def _shared_stop(self, row):
        if not row:
            return None
        shared = self.runtime.shared_ledger
        with shared._lock:
            stop = shared.db.execute('SELECT state FROM shared_stop_requests WHERE task_id=?',(row['task_id'],)).fetchone()
        return stop['state'] if stop else None

    def _queue_ahead(self, row):
        shared = self.runtime.shared_ledger
        with shared._lock:
            return shared.db.execute("""SELECT count(*) FROM shared_tasks t
                LEFT JOIN shared_dispatch_enrollments e USING(task_id)
                WHERE t.chat_id=? AND t.to_bot=? AND (t.created_at<? OR (t.created_at=? AND t.task_id<?))
                  AND ((t.status='queued' AND e.state='enrolled' AND e.source_app_id=t.from_bot AND e.local_child_id=t.local_child_id)
                    OR (t.status IN ('pending','acknowledged','running','waiting_user','waiting_agent','blocked') AND t.dispatch_message_id IS NOT NULL)
                    OR EXISTS(SELECT 1 FROM shared_stop_requests s WHERE s.task_id=t.task_id AND s.state='stop_pending')
                    OR EXISTS(SELECT 1 FROM shared_dispatch_leases l WHERE l.task_id=t.task_id AND l.state IN ('sending','unknown')))
                """,(row['chat_id'],row['to_bot'],row['created_at'],row['created_at'],row['task_id'])).fetchone()[0]

    @staticmethod
    def _approval_text(row):
        term = row.get('task_terminal_kind')
        if term in {'cancelled', 'timed_out', 'legacy_timed_out'}:
            history = {
                'pending': '原卡待审批记录已保留',
                'confirmed': '已记录同意',
                'declined': '已记录不同意',
                'expired': '历史审批已结束',
            }.get(row['state'], '审批状态未报告')
            if row['state'] in {'confirmed', 'declined'}:
                history += '；决定已交付' if row['delivery_state'] == 'delivered' else '（历史未交付）'
            term_text = {
                'cancelled': '任务已取消，禁止后续执行',
                'timed_out': '任务已到截止时间，禁止后续执行',
                'legacy_timed_out': '历史任务已超时，禁止后续执行',
            }[term]
            label = f'{history}；{term_text}'
            if row.get('task_stop_state') == 'stop_pending':
                label += '；外部执行停止待确认'
            return f"操作号 `{row['operation_key']}` · 原卡 `{row['message_id']}` · {label}"
        label = {'pending':'等待本人处理审批','confirmed':'已记录同意','declined':'已记录不同意','expired':'历史审批已结束'}.get(row['state'],'审批状态未报告')
        if row['state'] in {'confirmed','declined'} and row['delivery_state'] != 'delivered':
            label += '；等待执行资格' if row['recovery_state']=='resident' else '；恢复待核对'
            if row['reason']:
                label += '（'+row['reason']+'）'
        elif row['delivery_state']=='delivered':
            label += '；决定已交付'
        return f"操作号 `{row['operation_key']}` · 原卡 `{row['message_id']}` · {label}"


def format_task_status(rows):
    if not rows:
        return '未找到本人可查看的任务。'
    lines = ['**本人任务**']
    for row in rows:
        label = {'queued':'已保存，等待目标执行资格','blocked':'恢复待核对',
                 'waiting_user':'等待本人处理审批','running':'执行中',
                 'waiting_execution':'决定已记录，等待执行资格',
                 'peer_running':'目标已报告执行中',
                 'pending':'已保存，尚未开始','completed':'执行已完成，最终结果待交付',
                 'report_queued':'最终结果待交付','delivered':'最终结果已交付',
                 'done':'真实结果已收到','failed':'已收到目标失败结果','unknown':'当前阶段未报告'}.get(row.state,row.state)
        if row.state == 'waiting_agent':
            suffix = '' if row.last_confirmed_event and row.last_confirmed_event.startswith('已确认阶段：') else '，当前阶段未报告'
            label = '；'.join(f'等待{target}{suffix}' for target in row.waiting_for) or '等待目标'+suffix
        if row.state == 'waiting_user' and not row.approval_operations:
            label = '等待目标本人处理，详情未共享'
        if row.state == 'cancelled':
            label = '已取消后续协作；外部执行停止待确认' if row.stop_state=='stop_pending' else '已取消'
            if row.stop_state=='stopped':
                label += '；执行停止已确认' if row.waiting_for else '；本机执行已停止'
        if row.state == 'timed_out':
            label = '已到截止时间' if row.business_deadline is not None else '历史任务已超时'
            if row.stop_state == 'stop_pending':
                label += '；外部执行停止待确认'
        ident = f'任务 `{row.task_id}`' + (f'（`{row.short_task_id}`）' if row.short_task_id and row.short_task_id!=row.task_id else '')
        lines.append(f'- {ident}：{label}')
        if row.recovery_reason:
            lines.append('  恢复原因：'+row.recovery_reason)
        if row.queue_ahead is not None:
            lines.append(f'  同目标前方：{row.queue_ahead}')
        if row.business_deadline is not None:
            lines.append('  截止时间：'+deadline_label(row.business_deadline))
        for operation in row.approval_operations:
            lines.append('  '+operation)
        last = row.last_confirmed_event+' · '+deadline_label(row.last_confirmed_at) if row.last_confirmed_event and row.last_confirmed_at is not None else '未报告'
        lines.append('  最后确认事件：'+last)
        health = '接单尚未确认' if row.health_reason in {'ack_not_observed','awaiting_ack'} else {'healthy':'已观察到活动','attention':'活动证据待确认','unknown':'未报告'}.get(row.health_state,'未报告')
        lines.append('  健康观察：'+health)
    return '\n'.join(lines)
