from hashlib import sha256
import json
import sqlite3

import pytest

from test_muse_adapter import adapter, intake
from test_muse_cli import cli, config_in

BODY = '只返回 CLI_ACCEPT_OK'
DIGEST = sha256(BODY.encode()).hexdigest()


def setup(tmp_path):
    config = config_in(tmp_path)
    config.write_text(config.read_text().replace('[peers.muse]', 'acceptance_enabled = true\n[peers.muse]'))
    state = tmp_path / 'state/muse.db'
    with adapter(state, acceptance_enabled=True) as a:
        intake(a, body=BODY)
    return config, state


def snapshot(path):
    with sqlite3.connect(path.as_uri() + '?mode=ro', uri=True) as db:
        return list(db.iterdump()), db.execute('PRAGMA journal_mode').fetchone()


def test_describe_missing_installation_does_not_create_state(tmp_path):
    config = config_in(tmp_path)
    result = cli(config, ['describe'], payload={'message_id':'om_assignment'})
    assert result.returncode == 1 and result.stdout == ''
    assert not (tmp_path / 'state').exists()


def test_describe_is_private_readonly_and_does_not_initialize_or_expire(tmp_path):
    config, state = setup(tmp_path)
    before = snapshot(state)
    result = cli(config, ['describe'], payload={'message_id':'om_assignment'})
    assert result.returncode == 0, result.stderr
    description = json.loads(result.stdout)
    assert description['body'] == BODY and description['body_sha256'] == DIGEST
    assert description['control']['task_id'] == 'assignment'
    assert description['control']['root_task_id'] == 'root'
    assert 'token' not in description and 'digest' not in description
    assert snapshot(state) == before


def test_real_stdin_prepare_activate_and_readonly_ack_reconciliation(tmp_path):
    config, state = setup(tmp_path)
    arguments = {'message_id':'om_assignment','body_sha256':DIGEST}
    prep = cli(config, ['prepare'], payload=arguments)
    assert prep.returncode == 0, prep.stderr
    token = json.loads(prep.stdout)['token']
    arguments['token'] = token
    before = snapshot(state)
    ready = cli(config, ['activation-status'], payload=arguments)
    assert ready.returncode == 0 and json.loads(ready.stdout)['state'] == 'prepared'
    assert snapshot(state) == before
    assert cli(config, ['claim']).returncode == 1
    assert cli(config, ['dispatch'], payload={'token':token,'target':'hermes','body':'work'}).returncode == 1
    activated = cli(config, ['activate'], payload=arguments)
    assert activated.returncode == 0 and json.loads(activated.stdout)['state'] == 'active'
    before = snapshot(state)
    ready = cli(config, ['activation-status'], payload=arguments)
    assert ready.returncode == 0 and json.loads(ready.stdout)['state'] == 'active'
    assert token not in ready.stdout + ready.stderr
    assert snapshot(state) == before
    assert cli(config, ['activate'], payload=arguments).stdout == activated.stdout
    result = cli(config, ['report'], payload={'token':token,'body':'CLI_ACCEPT_OK'})
    assert result.returncode == 0 and json.loads(result.stdout)['to_agent'] == 'codex'


def test_readonly_activation_status_does_not_expire_prepared_or_active(tmp_path):
    config, state = setup(tmp_path)
    with adapter(state, acceptance_enabled=True, clock=lambda:0) as a:
        p = a.prepare_acceptance('om_assignment', DIGEST)
    args = {'token':p['token'],'message_id':'om_assignment','body_sha256':DIGEST}
    before = snapshot(state)
    result = cli(config, ['activation-status'], payload=args)
    assert result.returncode == 0 and json.loads(result.stdout)['state'] == 'expired'
    assert snapshot(state) == before
    with adapter(state, acceptance_enabled=True, clock=lambda:0) as a:
        a.activate_acceptance(**args)
    before = snapshot(state)
    result = cli(config, ['activation-status'], payload=args)
    assert result.returncode == 0 and json.loads(result.stdout)['state'] == 'operator_review'
    assert snapshot(state) == before


@pytest.mark.parametrize('fault',['token','digest','message','extra','duplicate_key'])
def test_helper_errors_do_not_leak_or_mutate_proofs(tmp_path,fault):
    config,state = setup(tmp_path)
    p = json.loads(cli(config,['prepare'],payload={'message_id':'om_assignment','body_sha256':DIGEST}).stdout)
    args = {'token':p['token'],'message_id':'om_assignment','body_sha256':DIGEST}
    if fault=='token': args['token']='SENSITIVE_BAD_TOKEN'
    elif fault=='digest': args['body_sha256']='0'*64
    elif fault=='message': args['message_id']='SENSITIVE_BAD_MESSAGE'
    elif fault=='extra': args['task_id']='another_task'
    before = snapshot(state)
    if fault=='duplicate_key':
        from collab_probe.muse_cli import read_arguments
        import io, sys
        from unittest.mock import patch
        with patch.object(sys,'stdin',io.StringIO('{"token":"one","token":"two"}')):
            with pytest.raises(ValueError): read_arguments({'token'})
        return
    result = cli(config,['activate'],payload=args)
    assert result.returncode == 1 and result.stdout == ''
    assert p['token'] not in result.stderr and 'SENSITIVE' not in result.stderr
    assert snapshot(state) == before


def test_read_description_rejects_another_scope_and_preserves_ledger(tmp_path):
    config,state=setup(tmp_path)
    config.write_text(config.read_text().replace('oc_team','oc_other'))
    before=snapshot(state)
    result=cli(config,['describe'],payload={'message_id':'om_assignment'})
    assert result.returncode==1 and result.stdout==''
    assert snapshot(state)==before


def test_readonly_status_is_bound_to_exact_receipt_and_roster(tmp_path):
    config, state = setup(tmp_path)
    with adapter(state, acceptance_enabled=True) as a:
        p = a.prepare_acceptance('om_assignment', DIGEST)
        intake(a, message='om_alias', body=BODY)
    args = {'token':p['token'], 'message_id':'om_alias', 'body_sha256':DIGEST}
    before = snapshot(state)
    result = cli(config, ['activation-status'], payload=args)
    assert result.returncode == 1 and result.stdout == ''
    assert snapshot(state) == before
    config.write_text(config.read_text().replace('ou_hermes_in_muse', 'ou_another_hermes'))
    result = cli(config, ['describe'], payload={'message_id':'om_assignment'})
    assert result.returncode == 1 and result.stdout == ''
    assert snapshot(state) == before


def test_readonly_status_does_not_call_an_inconsistent_terminal_state_expired(tmp_path):
    config, state = setup(tmp_path)
    with adapter(state, acceptance_enabled=True) as a:
        p = a.prepare_acceptance('om_assignment', DIGEST)
        args = {'token':p['token'], 'message_id':'om_assignment', 'body_sha256':DIGEST}
        a.activate_acceptance(**args)
        a.report(p['token'], 'CLI_ACCEPT_OK')
        # Prior stale-legacy-connection race could create this exact terminal
        # combination without activation. It requires operator review.
        a.ledger.db.execute("UPDATE muse_preparations SET state='prepared'")
    before = snapshot(state)
    result = cli(config, ['activation-status'], payload=args)
    assert result.returncode == 0 and json.loads(result.stdout)['state'] == 'operator_review'
    assert snapshot(state) == before
