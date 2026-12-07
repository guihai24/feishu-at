#!/usr/bin/env python3
"""Read-only, bounded identity evidence. Does not create tasks or send messages."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3

FIELDS = ('kind', 'message_id', 'emoji', 'notice_uuid', 'target', 'task', 'root',
          'category', 'stage', 'event', 'state', 'receipt', 'code', 'source_agent')


def check(path, scope, *, limit=1000):
    path = Path(path)
    if not 1 <= limit <= 1000:
        raise ValueError('limit must be between 1 and 1000')
    result = {'scope': scope, 'status': 'not_installed', 'items': []}
    if not path.exists():
        return result
    with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
        db.row_factory = sqlite3.Row
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for table in ('runtime_identity', 'feedback_scope'):
            if table in tables:
                identities = [row[0] for row in db.execute(f'SELECT scope FROM {table}')]
                if any(identity != scope for identity in identities):
                    raise ValueError('feedback probe scope mismatch')
        if not {'feedback_scope', 'feedback_items'} <= tables:
            return result
        if db.execute('SELECT scope FROM feedback_scope').fetchone() is None:
            raise ValueError('feedback probe scope missing')
        rows = db.execute('SELECT ' + ','.join(FIELDS) + ' FROM feedback_items ORDER BY rowid LIMIT ?', (limit+1,)).fetchall()
        result.update(status='installed', items=[dict(row) for row in rows[:limit]], truncated=len(rows)>limit)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['read', 'check'])
    parser.add_argument('--state', required=True)
    parser.add_argument('--scope', required=True)
    parser.add_argument('--limit', type=int, default=1000)
    parser.add_argument('--evidence', help='New private JSON evidence file, created exclusively')
    args = parser.parse_args()
    try:
        result = check(args.state, args.scope, limit=args.limit)
        encoded = json.dumps(result, ensure_ascii=False) + '\n'
        if args.evidence:
            fd = os.open(args.evidence, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, 'w') as stream:
                stream.write(encoded)
        print(encoded, end='')
        return 0
    except Exception as exc:
        print(json.dumps({'error': type(exc).__name__}))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
