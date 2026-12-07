"""Real CLI/SQLite boundary with bounded SDK substitutes."""
import io
import json
import pytest

from collab_probe import muse_cli
from notification_helpers import APPS, MUSE, USER, DISCLOSURE, ordinary, services
from test_muse_cli import cli, config_in
from test_muse_adapter import QueryAPI, adapter


def configured(tmp_path, enabled=True):
    p = config_in(tmp_path)
    if enabled is not None:
        p.write_text(p.read_text().replace('[peers.muse]',
                     f'notification_enabled = {str(enabled).lower()}\nallowed_users = ["{USER}"]\n[peers.muse]'))
    return p


def test_default_off_commands_never_create_state_or_require_credentials(tmp_path):
    p = configured(tmp_path, enabled=None)
    for command in ['notification-register','notification-flush','notification-reconcile']:
        result = cli(p,[command],payload=DISCLOSURE | {'message_id':'om_assignment'})
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == {'enabled':False}
        assert not (tmp_path/'state').exists()
    result=cli(p,['notification-status'])
    assert result.returncode==0 and json.loads(result.stdout)=={'scope':MUSE.scope,'items':[]}


def test_status_keeps_attempting_and_business_rows_unchanged_without_adapter(tmp_path, monkeypatch, capsys):
    p=configured(tmp_path)
    with services(tmp_path/'state/muse.db') as (ss,aa):
        from notification_helpers import register
        key=register(ss[0])['key']
        aa[0].ledger.db.execute("UPDATE notification_intents SET state='attempting' WHERE key=?",(key,))
        before=list(aa[0].ledger.db.iterdump())
        def forbidden(*args,**kwargs): raise AssertionError('status invoked a mutating adapter or SDK')
        monkeypatch.setattr(muse_cli,'MuseAdapter',forbidden)
        monkeypatch.setattr(muse_cli,'sdk_client',forbidden)
        assert muse_cli.main(['--config',str(p),'notification-status'])==0
        assert json.loads(capsys.readouterr().out)['items'][0]['state']=='attempting'
        assert list(aa[0].ledger.db.iterdump())==before


def test_cli_register_and_flush_through_real_store_with_sdk_boundary(tmp_path, monkeypatch, capsys):
    p=configured(tmp_path)
    with adapter(tmp_path/'state/muse.db'): pass
    monkeypatch.setattr(muse_cli,'sdk_client',lambda *args,**kwargs: None)
    monkeypatch.setattr(muse_cli,'FeishuMessageAPI',lambda *args: QueryAPI(ordinary()))
    monkeypatch.setattr('sys.stdin',io.StringIO(json.dumps(DISCLOSURE | {'message_id':'om_assignment'})))
    assert muse_cli.main(['--config',str(p),'notification-register'])==0
    assert json.loads(capsys.readouterr().out)['state']=='pending'
    from collab_probe import notification_transport
    from types import SimpleNamespace
    captured=[]
    monkeypatch.setattr(notification_transport,'FeishuNotificationTransport',lambda *args: SimpleNamespace(
        send=lambda item:captured.append(item) or 'om_real_cli_notice'))
    assert muse_cli.main(['--config',str(p),'notification-flush'])==0
    assert json.loads(capsys.readouterr().out)['state']=='sent'
    assert len(captured)==1
    assert muse_cli.main(['--config',str(p),'notification-flush'])==0
    assert json.loads(capsys.readouterr().out) is None
    assert len(captured)==1


def test_new_registration_after_empty_snapshot_stays_pending_without_a_send(tmp_path,monkeypatch,capsys):
    # Catches None transport claiming and poisoning a concurrent fresh intent.
    p=configured(tmp_path)
    with services(tmp_path/'state/muse.db') as (ss,aa):
        from collab_probe.notification_store import NotificationStore
        from notification_helpers import register
        original=NotificationStore.items
        def stale_snapshot(store):
            old=original(store)
            register(ss[0])
            return old
        monkeypatch.setattr(NotificationStore,'items',stale_snapshot)
        assert muse_cli.main(['--config',str(p),'notification-flush'])==0
        assert json.loads(capsys.readouterr().out) is None
        assert original(ss[0].store)[0]['state']=='pending'


@pytest.mark.parametrize('payload', [
    '{"message_id":"om_assignment","message_id":"om_other"}',
    json.dumps(DISCLOSURE | {'message_id':'om_assignment','target':'ou_other'}),
    json.dumps(DISCLOSURE | {'message_id':'om_assignment','approved':True}),
    json.dumps(DISCLOSURE | {'message_id':'om_assignment','purpose':'x'*32769}),
])
def test_bad_stdin_never_contacts_sdk_or_leaks_input(tmp_path,monkeypatch,capsys,payload):
    p=configured(tmp_path)
    with adapter(tmp_path/'state/muse.db'): pass
    monkeypatch.setattr('sys.stdin',io.StringIO(payload))
    called=[]
    monkeypatch.setattr(muse_cli,'sdk_client',lambda *args,**kwargs:called.append(True))
    assert muse_cli.main(['--config',str(p),'notification-register'])==1
    output=capsys.readouterr()
    assert output.out=='' and json.loads(output.err)=={'error':'ValueError'}
    assert called==[]
