"""Strict main-only helpers across real process, SQLite and SDK boundaries."""
from contextlib import contextmanager
from copy import deepcopy
import importlib
import io
import json
import os
import sqlite3
import subprocess
import sys
from types import SimpleNamespace as N

import pytest

from collab_probe import muse_cli
from decision_channel_helpers import PRIVATE, reply, response, service_class
from notification_helpers import MUSE, USER, business_rows, ordinary, services
from test_confirmation_cli import config as ab_config
from test_confirmation_service import confirmation_chain
from test_decision_channel_transport import official, sdk_response
from test_muse_cli import ROOT
from test_muse_adapter import QueryAPI, adapter


COMMANDS = ('decision-register', 'decision-flush', 'decision-status',
            'decision-reconcile', 'decision-record', 'decision-check', 'decision-match')
KEY = '00000000-0000-0000-0000-000000000001'
CANARY = 'PRIVATE_INPUT_CANARY'


def configured(tmp_path, enabled=True):
    config = ab_config(tmp_path)
    if enabled is not None:
        value = str(enabled).lower() if type(enabled) is bool else enabled
        config.write_text(config.read_text().replace('[peers.muse]',
                          f'decision_channels_enabled = {value}\n[peers.muse]'))
    return config


def module():
    assert (ROOT / 'collab_probe/decision_channel_cli.py').is_file(), 'strict decision channel dispatcher required'
    return importlib.import_module('collab_probe.decision_channel_cli')


def forbidden(*args, **kwargs):
    raise AssertionError('PRIVATE_FORBIDDEN_SDK_OR_MUTATION')


def child(config, command, stdin='', *, guarded=False):
    env = {k: v for k, v in os.environ.items()
           if k not in {'PYTHONPATH', 'TEST_MUSE_APP_ID', 'TEST_MUSE_APP_SECRET'}}
    if guarded:
        script = '''import socket, sys
from collab_probe import muse_cli, ledger
def forbidden(*args, **kwargs): raise AssertionError("PRIVATE_FORBIDDEN_SDK_OR_MUTATION")
muse_cli.sdk_client = muse_cli.MuseAdapter = ledger.Ledger = forbidden
socket.socket = socket.create_connection = forbidden
raise SystemExit(muse_cli.main(sys.argv[1:]))
'''
        args = [sys.executable, '-c', script]
    else:
        args = [sys.executable, '-m', 'collab_probe.muse_cli']
    return subprocess.run(args + ['--config', str(config), command], input=stdin,
                          capture_output=True, text=True, cwd=ROOT, env=env, timeout=15)


def invoke(config, command, payload, monkeypatch, capsys):
    monkeypatch.setattr(sys, 'stdin', io.StringIO('' if payload is None else json.dumps(payload)))
    code = muse_cli.main(['--config', str(config), command])
    output = capsys.readouterr()
    assert code == 0, output.err
    assert output.err == ''
    return json.loads(output.out)


@pytest.mark.parametrize('enabled', [None, False])
def test_disabled_child_never_reads_stdin_or_creates_state_or_sdk(tmp_path, enabled):
    config = configured(tmp_path, enabled)
    for command in COMMANDS:
        result = child(config, command, '' if command == 'decision-status' else CANARY * 4000, guarded=True)
        assert result.returncode == 0, result.stderr
        expected = {'scope': MUSE.scope, 'items': []} if command == 'decision-status' else {'enabled': False}
        assert json.loads(result.stdout) == expected and result.stderr == ''
        assert not (tmp_path / 'state').exists()


@pytest.mark.parametrize('value', ['"true"', '1', '[]'])
def test_flag_type_is_strict_bool_before_state_or_sdk(tmp_path, value):
    config = configured(tmp_path, value)
    result = child(config, 'decision-register', CANARY, guarded=True)
    assert result.returncode == 1 and json.loads(result.stderr) == {'error': 'ValueError'}
    assert result.stdout == '' and CANARY not in result.stderr
    assert not (tmp_path / 'state').exists()


@pytest.mark.parametrize('ab', ['notification', 'confirmation'])
@pytest.mark.parametrize('value', ['false', '"true"'])
def test_enabled_flag_requires_both_original_boolean_flags(tmp_path, ab, value):
    config = configured(tmp_path)
    config.write_text(config.read_text().replace(f'{ab}_enabled = true', f'{ab}_enabled = {value}'))
    result = child(config, 'decision-register', CANARY, guarded=True)
    assert result.returncode == 1 and json.loads(result.stderr) == {'error': 'ValueError'}
    assert not (tmp_path / 'state').exists()


def test_loader_accepts_existing_fixture_and_defaults_false(tmp_path):
    config = configured(tmp_path, None)
    assert module().load_decision_channel_config(config) is False
    config = configured(tmp_path, True)
    assert module().load_decision_channel_config(config) is True
    assert muse_cli.load_config(config)[0] == MUSE


@contextmanager
def fixture(config):
    with services(config.parent / 'state/muse.db') as (notifications, adapters):
        service = service_class()(notifications[0])
        api = QueryAPI(ordinary())
        api.responses['om_assignment']['data']['items'][0]['create_time'] = '1000000'
        yield service, api, adapters[0]


def bind_remote(monkeypatch, service, api):
    """Keep API/transport/request builders real; substitute remote SDK methods."""
    requests = []

    def get(request):
        assert not service.store.ledger.db.in_transaction
        return sdk_response('get', deepcopy(api.responses[request.message_id]))

    def create(request):
        assert not service.store.ledger.db.in_transaction
        requests.append(request)
        item = dict(service.store.ledger.db.execute(
            'SELECT * FROM decision_channel_deliveries WHERE uuid=?', (request.request_body.uuid,)).fetchone())
        notice = official(item)
        api.responses[notice['message_id']] = response(notice)
        return sdk_response('create', response(notice) | {'data': notice})

    def list_messages(request):
        assert not service.store.ledger.db.in_transaction
        messages = [r['data']['items'][0] for mid, r in api.responses.items()
                    if mid.endswith('_actual') and r['data']['items'][0]['chat_id'] == request.container_id]
        return sdk_response('list', {'code': 0, 'data': {'items': messages, 'has_more': False}})

    client = N(_config=N(app_id=MUSE.app_id, timeout=5), im=N(v1=N(message=N(get=get, create=create, list=list_messages))))
    monkeypatch.setattr(muse_cli, 'sdk_client', lambda *args, **kwargs: client)
    monkeypatch.setattr(muse_cli, 'MuseAdapter', forbidden)
    return requests


def test_actual_cli_register_flush_match_record_check_and_child_status(tmp_path, monkeypatch, capsys):
    config = configured(tmp_path)
    with fixture(config) as (service, api, host):
        before = business_rows(host)
        requests = bind_remote(monkeypatch, service, api)
        operation = invoke(config, 'decision-register', PRIVATE | {'message_id': 'om_assignment'}, monkeypatch, capsys)
        key = operation['key']
        assert invoke(config, 'decision-register', PRIVATE | {'message_id': 'om_assignment'}, monkeypatch, capsys) == operation
        assert invoke(config, 'decision-flush', None, monkeypatch, capsys) == {
            'key': key, 'channel': 'dm', 'state': 'sent', 'host_acceptance': 'unsupported'}
        assert invoke(config, 'decision-flush', None, monkeypatch, capsys)['channel'] == 'group'
        assert [(r.receive_id_type, r.request_body.receive_id) for r in requests] == [
            ('open_id', USER), ('chat_id', MUSE.chat_id)]
        assert requests[0].request_body.uuid != requests[1].request_body.uuid
        notice = api.responses['om_dm_actual']['data']['items'][0]
        confirmation = reply(api, notice, mid='om_dm_reply')
        confirmation['create_time'] = str(int(notice['create_time']) + 1000)
        match = invoke(config, 'decision-match', {'message_id': confirmation['message_id']}, monkeypatch, capsys)
        assert match == {'key': key, 'channel': 'dm', 'confirmation_message_id': 'om_dm_reply'}
        args = {'key': key, 'confirmation_message_id': match['confirmation_message_id']}
        recorded = invoke(config, 'decision-record', args, monkeypatch, capsys)
        assert recorded['decision'] == 'confirmed' and recorded['host_acceptance'] == 'unsupported'
        assert invoke(config, 'decision-record', args, monkeypatch, capsys) == recorded
        assert invoke(config, 'decision-check', {'key': key}, monkeypatch, capsys) == recorded
        dump = list(service.store.ledger.db.iterdump())
        result = child(config, 'decision-status', guarded=True)
        assert result.returncode == 0, result.stderr
        status = json.loads(result.stdout)['items'][0]
        assert status['decision'] == 'confirmed' and status['channel'] == 'dm'
        assert all(value not in result.stdout for name, value in PRIVATE.items() if name != 'risk')
        assert list(service.store.ledger.db.iterdump()) == dump
        assert business_rows(host) == before


def test_cli_reconcile_uses_persisted_unknown_binding_without_resend(tmp_path, monkeypatch, capsys):
    config = configured(tmp_path)
    with fixture(config) as (service, api, host):
        requests = bind_remote(monkeypatch, service, api)
        key = invoke(config, 'decision-register', PRIVATE | {'message_id': 'om_assignment'}, monkeypatch, capsys)['key']
        invoke(config, 'decision-flush', None, monkeypatch, capsys)
        service.store.ledger.db.execute("UPDATE decision_channel_deliveries SET state='unknown' WHERE key=? AND channel='dm'", (key,))
        item = service.store.delivery(key, 'dm')
        result = invoke(config, 'decision-reconcile', dict(key=key, channel='dm', start_time=0,
                        end_time=int(item['attempted_at']) + 3), monkeypatch, capsys)
        assert result == {'key': key, 'channel': 'dm', 'state': 'sent', 'host_acceptance': 'unsupported'}
        assert len(requests) == 1
        assert service.store.delivery(key, 'dm')['uuid'] == item['uuid']


@pytest.mark.parametrize('command,payload', [
    ('decision-register', '{"message_id":"om_a","message_id":"om_b"}'),
    ('decision-register', json.dumps(PRIVATE | {'message_id': 'om_assignment', 'actor': CANARY})),
    ('decision-register', json.dumps(PRIVATE | {'message_id': 'om_assignment', 'purpose': CANARY * 4000})),
    ('decision-register', json.dumps(PRIVATE | {'message_id': 'om_assignment', 'purpose': CANARY * 30})),
    ('decision-register', json.dumps(PRIVATE | {'message_id': 'om_assignment', 'risk': 'safe'})),
    ('decision-register', json.dumps(PRIVATE | {'message_id': CANARY})),
    ('decision-record', json.dumps({'key': KEY, 'confirmation_message_id': 'om_reply', 'receipt': CANARY})),
    ('decision-record', json.dumps({'key': KEY, 'confirmation_message_id': 'om_reply', 'decision': CANARY})),
    ('decision-record', json.dumps({'key': KEY, 'confirmation_message_id': 'om_reply', 'user': CANARY})),
    ('decision-record', json.dumps({'key': KEY, 'confirmation_message_id': 'om_reply', 'choice': CANARY})),
    ('decision-record', json.dumps({'key': KEY, 'confirmation_message_id': 'om_reply', 'platform_approved': True})),
    ('decision-record', json.dumps({'key': KEY, 'confirmation_message_id': CANARY})),
    ('decision-check', json.dumps({'key': CANARY})),
    ('decision-check', json.dumps({'key': KEY, 'message_id': 'om_a'})),
    ('decision-match', json.dumps({'message_id': CANARY})),
    ('decision-match', json.dumps({'message_id': 'om_a', 'channel': 'dm'})),
    ('decision-reconcile', json.dumps({'key': KEY, 'channel': 'other', 'start_time': 0, 'end_time': 1})),
    ('decision-reconcile', json.dumps({'key': KEY, 'channel': 'dm', 'start_time': True, 'end_time': 1})),
    ('decision-reconcile', json.dumps({'key': KEY, 'channel': 'dm', 'start_time': 2, 'end_time': 1})),
    ('decision-flush', '{}'), ('decision-status', '{"actor":"PRIVATE_INPUT_CANARY"}'),
])
def test_invalid_arguments_child_reports_only_type_without_state_sdk_or_canary(tmp_path, command, payload):
    config = configured(tmp_path)
    result = child(config, command, payload, guarded=True)
    assert result.returncode == 1 and result.stdout == ''
    assert json.loads(result.stderr) == {'error': 'ValueError'}
    assert CANARY not in result.stderr and not (tmp_path / 'state').exists()


@pytest.mark.parametrize('command,payload', [
    ('decision-register', PRIVATE | {'message_id': 'om_assignment'}),
    ('decision-record', {'key': KEY, 'confirmation_message_id': 'om_reply'}),
    ('decision-check', {'key': KEY}),
    ('decision-reconcile', {'key': KEY, 'channel': 'dm', 'start_time': 0, 'end_time': 1}),
])
def test_missing_mutation_state_never_initializes_database(tmp_path, command, payload):
    config = configured(tmp_path)
    result = child(config, command, json.dumps(payload), guarded=True)
    assert result.returncode == 1 and json.loads(result.stderr) == {'error': 'LedgerError'}
    assert not (tmp_path / 'state').exists()


@pytest.mark.parametrize('state_kind', ['missing', 'ordinary', 'pending', 'unknown'])
def test_match_without_registered_sent_receipt_is_readonly_and_sdk_free(tmp_path, state_kind):
    config = configured(tmp_path)
    state = tmp_path / 'state/muse.db'
    if state_kind != 'missing':
        with services(state) as (notifications, hosts):
            if state_kind in {'pending', 'unknown'}:
                service = service_class()(notifications[0])
                operation = service.register('om_assignment', QueryAPI(ordinary()), **PRIVATE)
                if state_kind == 'unknown':
                    hosts[0].ledger.db.execute("UPDATE decision_channel_deliveries SET state='unknown',receipt='om_unknown',chat_id='oc_dm' WHERE key=?", (operation['key'],))
    before = state.read_bytes() if state.exists() else None
    result = child(config, 'decision-match', '{"message_id":"om_ordinary"}', guarded=True)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) is None
    assert (state.read_bytes() if state.exists() else None) == before
    if state_kind == 'ordinary':
        with sqlite3.connect(state) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name LIKE 'decision_channel_%'").fetchall()


@pytest.mark.parametrize('fault', ['foreign_scope', 'foreign_binding', 'symlink', 'hardlink', 'public_parent', 'public_file'])
def test_untrusted_state_rejected_before_ddl_or_sdk(tmp_path, fault):
    config = configured(tmp_path)
    state = tmp_path / 'state/muse.db'
    with adapter(state):
        pass
    if fault in {'foreign_scope', 'foreign_binding'}:
        with sqlite3.connect(state) as db:
            if fault == 'foreign_scope':
                db.execute("UPDATE runtime_identity SET scope='foreign'")
            else:
                db.execute("UPDATE muse_identity SET binding='{}'")
    elif fault == 'symlink':
        actual = state.with_name('actual.db')
        state.rename(actual)
        state.symlink_to(actual)
    elif fault == 'hardlink':
        os.link(state, state.with_name('alias.db'))
    elif fault == 'public_parent':
        state.parent.chmod(0o755)
    else:
        state.chmod(0o644)
    before = state.read_bytes()
    result = child(config, 'decision-register', json.dumps(PRIVATE | {'message_id': 'om_assignment'}), guarded=True)
    assert result.returncode == 1 and json.loads(result.stderr) == {'error': 'LedgerError'}
    assert state.read_bytes() == before
    with sqlite3.connect(state) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name LIKE 'decision_channel_%'").fetchall()


def test_legacy_b_key_delegates_and_never_records_second_choice(tmp_path, monkeypatch, capsys):
    config = configured(tmp_path)
    with services(tmp_path / 'state/muse.db') as (notifications, hosts):
        key, api = confirmation_chain(notifications[0])
        service = service_class()(notifications[0])
        bind_remote(monkeypatch, service, api)
        recorded = invoke(config, 'decision-record', {'key': key, 'confirmation_message_id': 'om_confirmation'}, monkeypatch, capsys)
        assert recorded['decision'] == 'confirmed' and recorded['channel'] == 'group'
        assert invoke(config, 'decision-check', {'key': key}, monkeypatch, capsys) == recorded
        assert hosts[0].ledger.db.execute('SELECT count(*) FROM confirmation_decisions').fetchone()[0] == 1
        assert hosts[0].ledger.db.execute('SELECT count(*) FROM decision_channel_decisions').fetchone()[0] == 0


def test_enabled_empty_status_does_not_create_channel_schema(tmp_path):
    config = configured(tmp_path)
    with adapter(tmp_path / 'state/muse.db') as host:
        before = list(host.ledger.db.iterdump())
        result = child(config, 'decision-status', guarded=True)
        assert result.returncode == 0 and json.loads(result.stdout) == {'scope': MUSE.scope, 'items': []}
        assert list(host.ledger.db.iterdump()) == before
