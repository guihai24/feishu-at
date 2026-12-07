"""Host-owned execution boundary; never accepted as a model tool argument."""
from dataclasses import dataclass


@dataclass(frozen=True)
class PeerWait:
    task: str
    attempt: str
    session: str
    generation: int

    def __post_init__(self):
        if not all(isinstance(x, str) and x for x in (self.task, self.attempt, self.session)):
            raise ValueError("concrete host wait binding required")
        if type(self.generation) is not int or self.generation < 1:
            raise ValueError("positive wait generation required")


class NativePeerBoundary:
    """Evidence from the current native turn, independent of pipe flush ACK."""
    def __init__(self, session, turn):
        self.session, self.turn = session, turn
        self.active_items = set()
        self.pending_results = set()

    def observe(self, frame):
        import json
        params = frame.get('params') or {}
        if params.get('threadId') != self.session or params.get('turnId') != self.turn:
            return
        item = params.get('item') or {}
        ident = item.get('id')
        if not ident:
            return
        method = frame.get('method')
        if method == 'item/started' and item.get('type') in {'commandExecution', 'fileChange', 'mcpToolCall', 'dynamicToolCall'}:
            self.active_items.add(ident)
        if method != 'item/completed':
            return
        self.active_items.discard(ident)
        if (item.get('type') != 'mcpToolCall' or item.get('server') != 'collaboration'
                or item.get('tool') != 'collab_results' or item.get('status') != 'completed'
                or item.get('error')):
            return
        args, result = item.get('arguments'), item.get('result')
        if not isinstance(args, dict) or not isinstance(result, dict) or result.get('isError'):
            return
        generation = args.get('generation')
        if type(generation) is not int or generation < 1:
            return
        content = result.get('content')
        if not isinstance(content, list) or len(content) != 1 or content[0].get('type') != 'text':
            return
        try:
            output = json.loads(content[0]['text'])
        except (KeyError, TypeError, ValueError):
            return
        if (isinstance(output, dict) and output.get('state') == 'pending'
                and type(output.get('generation')) is int and output['generation'] == generation
                and isinstance(output.get('task_id'), str)):
            self.pending_results.add((output['task_id'], generation))

    def can_yield(self, wait):
        return (isinstance(wait, PeerWait) and not self.active_items
                and (wait.task, wait.generation) in self.pending_results)
