import importlib.util
from pathlib import Path
import sqlite3
import pytest
from collab_probe.ledger import Ledger
from collab_probe.feedback import FeedbackStore
from collab_probe.roster import Endpoint

ROOT = Path(__file__).resolve().parents[1]

def probe():
    spec = importlib.util.spec_from_file_location('feedback_probe', ROOT/'scripts/probe_task_feedback.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def test_not_installed_no_schema_mutation(tmp_path):
    path = tmp_path/'db'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE unrelated(body TEXT)')
    before = path.read_bytes()
    assert probe().check(path, 'cli:oc')['status'] == 'not_installed'
    assert path.read_bytes() == before
    assert probe().check(tmp_path/'missing', 'cli:oc')['status'] == 'not_installed'
    assert not (tmp_path/'missing').exists()

def test_private_identity_only_and_scope(tmp_path):
    endpoint = Endpoint('muse', 'cli_m', 'oc_g', {'muse':'ou_m'})
    path = tmp_path/'db'
    with Ledger(path) as ledger:
        store = FeedbackStore(ledger, endpoint)
        store.register_ordinary('om_fresh', 'ou_human')
        ledger.db.execute('CREATE TABLE secret(body TEXT)')
        ledger.db.execute('INSERT INTO secret VALUES (?)', ('PRIVATE BODY TOKEN',))
    before = path.read_bytes()
    result = probe().check(path, endpoint.scope)
    assert result['status'] == 'installed'
    assert result['items'][0]['stage'] == 'received'
    assert 'PRIVATE' not in str(result)
    assert 'key' not in result['items'][0]
    assert path.read_bytes() == before
    with pytest.raises(ValueError, match='scope'):
        probe().check(path, 'foreign:oc_g')

def test_cli_private_evidence_is_exclusive_and_readonly(tmp_path):
    import json
    import subprocess
    import sys
    state=tmp_path/'db'
    with sqlite3.connect(state) as db:
        db.execute('CREATE TABLE unrelated(body TEXT)')
    before=state.read_bytes()
    evidence=tmp_path/'evidence.json'
    command=[sys.executable,str(ROOT/'scripts/probe_task_feedback.py'),'check','--state',str(state),'--scope','cli:oc','--evidence',str(evidence)]
    run=subprocess.run(command,capture_output=True,text=True)
    assert run.returncode==0
    assert json.loads(run.stdout)['status']=='not_installed'
    assert evidence.stat().st_mode & 0o777 == 0o600
    assert state.read_bytes()==before
    saved=evidence.read_bytes()
    assert subprocess.run(command,capture_output=True).returncode==1
    assert evidence.read_bytes()==saved
