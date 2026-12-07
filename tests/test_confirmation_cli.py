"""Default-off and authenticated reply JSON over the existing CLI boundary."""
import io
import json

import pytest

from collab_probe import muse_cli
from notification_helpers import MUSE, services
from test_notification_cli import configured
from test_muse_cli import cli
from test_confirmation_service import confirmation_chain


def config(tmp_path, enabled=True):
    p = configured(tmp_path)
    if enabled is not None:
        p.write_text(p.read_text().replace('[peers.muse]',
                      f'confirmation_enabled = {str(enabled).lower()}\n[peers.muse]'))
    return p


def test_default_off_confirmation_commands_never_create_state_or_contact_network(tmp_path):
    p = config(tmp_path,enabled=None)
    for command in ['confirmation-record','confirmation-check']:
        result = cli(p,[command],payload={'approved':True})
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == {'enabled':False}
        assert not (tmp_path/'state').exists()
    result = cli(p,['confirmation-status'])
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {'scope':MUSE.scope,'items':[]}


def test_enabled_record_check_and_status_use_real_persistence_without_adapter(tmp_path,monkeypatch,capsys):
    p = config(tmp_path)
    with services(tmp_path/'state/muse.db') as (ss,aa):
        key, api = confirmation_chain(ss[0])
        monkeypatch.setattr(muse_cli,'sdk_client',lambda *args,**kwargs:None)
        monkeypatch.setattr(muse_cli,'FeishuMessageAPI',lambda *args:api)
        def forbidden(*args,**kwargs): raise AssertionError('unexpected adapter or SDK')
        monkeypatch.setattr(muse_cli,'MuseAdapter',forbidden)
        monkeypatch.setattr('sys.stdin',io.StringIO(json.dumps({'key':key,'confirmation_message_id':'om_confirmation'})))
        assert muse_cli.main(['--config',str(p),'confirmation-record']) == 0
        recorded = json.loads(capsys.readouterr().out)
        assert recorded['decision'] == 'confirmed'
        monkeypatch.setattr('sys.stdin',io.StringIO(json.dumps({'key':key})))
        assert muse_cli.main(['--config',str(p),'confirmation-check']) == 0
        assert json.loads(capsys.readouterr().out) == recorded
        before = list(aa[0].ledger.db.iterdump())
        monkeypatch.setattr(muse_cli,'sdk_client',forbidden)
        assert muse_cli.main(['--config',str(p),'confirmation-status']) == 0
        assert json.loads(capsys.readouterr().out)['items'] == [recorded]
        assert list(aa[0].ledger.db.iterdump()) == before


@pytest.mark.parametrize('payload', [
    '{"key":"a","key":"b","confirmation_message_id":"om_confirmation"}',
    json.dumps({'key':'a','confirmation_message_id':'om_confirmation','approved':True}),
    json.dumps({'key':'a','confirmation_message_id':'om_confirmation','decision':'confirmed'}),
    json.dumps({'key':'a','confirmation_message_id':'om_confirmation','target':'ou_other'}),
    json.dumps({'key':'a'*32769,'confirmation_message_id':'om_confirmation'}),
])
def test_bad_confirmation_json_never_contacts_sdk_or_leaks_input(tmp_path,monkeypatch,capsys,payload):
    p = config(tmp_path)
    monkeypatch.setattr('sys.stdin',io.StringIO(payload))
    calls=[]
    monkeypatch.setattr(muse_cli,'sdk_client',lambda *args,**kwargs:calls.append(True))
    assert muse_cli.main(['--config',str(p),'confirmation-record']) == 1
    output = capsys.readouterr()
    assert not calls and output.out == '' and json.loads(output.err) == {'error':'ValueError'}
    assert not (tmp_path/'state').exists()


@pytest.mark.parametrize('value', ['"yes"','1','true'])
def test_confirmation_config_requires_bool_and_enabled_notifications(tmp_path,value):
    p = configured(tmp_path,enabled=False)
    p.write_text(p.read_text().replace('[peers.muse]',f'confirmation_enabled = {value}\n[peers.muse]'))
    result = cli(p,['confirmation-record'],payload={})
    assert result.returncode == 1 and json.loads(result.stderr) == {'error':'ValueError'}
    assert not (tmp_path/'state').exists()
