"""Isolated Codex configuration with explicit denial of execution escalation."""

import json
from pathlib import Path
import tomllib

from openai_codex import CodexConfig


def item_types(items):
    return [item.model_dump(mode="json").get("type") for item in items]


def reject_approval(method,params):
    if method in {"item/commandExecution/requestApproval", "item/fileChange/requestApproval"}:
        return {"decision":"decline"}
    return {}


def prepare_config(work: Path, original: Path) -> CodexConfig:
    data=tomllib.loads((original/"config.toml").read_text())
    home=work/"codex-home";home.mkdir(parents=True,exist_ok=True)
    auth=home/"auth.json"
    if not auth.exists():auth.symlink_to(original/"auth.json")
    provider_id=data.get("model_provider","openai")
    provider=data.get("model_providers",{}).get(provider_id,{})
    lines=[f'model = {json.dumps(data.get("model","gpt-6.1-sol"))}',
           f'model_provider = {json.dumps(provider_id)}',
           'model_reasoning_effort = "low"', 'approval_policy = "never"',
           'sandbox_mode = "read-only"', 'cli_auth_credentials_store = "file"']
    if provider:
        lines.append(f'[model_providers.{json.dumps(provider_id)}]')
        for key in ("name","base_url","wire_api","env_key","requires_openai_auth"):
            if key in provider:lines.append(f'{key} = {json.dumps(provider[key])}')
    (home/"config.toml").write_text("\n".join(lines)+"\n")
    env={"CODEX_HOME":str(home)}
    env_key=provider.get("env_key")
    auth_data=json.loads((original/"auth.json").read_text())
    if env_key and auth_data.get("OPENAI_API_KEY"):
        env[env_key]=auth_data["OPENAI_API_KEY"]
    return CodexConfig(cwd=str(work),env=env,experimental_api=False,
                       client_name="feishu_collab_isolated_probe")
