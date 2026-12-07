import json

from collab_probe.codex_probe import prepare_config, reject_approval, item_types
from openai_codex.generated.v2_all import ThreadItem


def test_probe_home_is_independent_and_does_not_copy_secret(tmp_path):
    original=tmp_path/"original"
    original.mkdir()
    (original/"auth.json").write_text(json.dumps({"OPENAI_API_KEY":"fake-secret-for-test"}))
    (original/"config.toml").write_text('model="gpt-6.1-sol"\nmodel_provider="probe"\n[model_providers.probe]\nname="test"\nbase_url="https://example.test/v1"\nwire_api="responses"\nenv_key="OPENAI_API_KEY"\n')
    work=tmp_path/"work";work.mkdir()
    config=prepare_config(work,original)
    assert config.experimental_api is False
    assert config.env["CODEX_HOME"] != str(original)
    home=work/"codex-home"
    assert (home/"auth.json").is_symlink()
    assert "fake-secret" not in (home/"config.toml").read_text()
    assert "https://example.test/v1" in (home/"config.toml").read_text()


def test_probe_rejects_any_execution_escalation():
    assert reject_approval("item/commandExecution/requestApproval",{}) == {"decision":"decline"}
    assert reject_approval("item/fileChange/requestApproval",{}) == {"decision":"decline"}


def test_rootmodel_item_types_are_serialized_before_classification():
    item=ThreadItem.model_validate({"type":"agentMessage","id":"i1","text":"hello","phase":"final_answer"})
    assert item_types([item]) == ["agentMessage"]
