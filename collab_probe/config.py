"""Operator configuration stores identities and credential references only."""
from dataclasses import dataclass
from pathlib import Path
import tomllib

from .feishu_probe import read_env
from .roster import Endpoint


@dataclass(frozen=True)
class RuntimeConfig:
    endpoint: Endpoint
    state: Path
    credential_file: Path
    credential_prefix: str
    mode: str
    allowed_users: frozenset
    codex_home: Path
    hermes_home: Path
    hermes_source: Path

    feedback_enabled: bool = False
    interactive_approvals: bool = False
    workspace: Path | None = None
    display_name: str | None = None
    dm_enabled: bool = True
    strict_workspace_fence: bool = False
    engine: str = "codex"
    binding_names: dict | None = None
    collab_style: str = "natural"
    max_group_relays: int = 10

    def credentials(self):
        values = read_env(self.credential_file)
        app = values.get(self.credential_prefix + "APP_ID")
        secret = values.get(self.credential_prefix + "APP_SECRET")
        if app != self.endpoint.app_id:
            raise ValueError("credential application mismatch")
        if not secret:
            raise ValueError("missing application secret")
        return app, secret

    def client(self, *, timeout=None):
        import lark_oapi as lark
        app, secret = self.credentials()
        builder = lark.Client.builder().app_id(app).app_secret(secret).log_level(lark.LogLevel.ERROR)
        if timeout is not None:
            builder.timeout(timeout)
        return builder.build()


def load_config(path, agent):
    path = Path(path).expanduser().resolve()
    data = tomllib.loads(path.read_text())
    row = data["agents"][agent]
    def resolve(value):
        p = Path(value).expanduser()
        return p if p.is_absolute() else path.parent / p
    mode = row.get("mode", "native" if agent == "hermes" else "gateway")
    if mode not in {"gateway", "native"}:
        raise ValueError("invalid receiver mode")
    if "app_secret" in row:
        raise ValueError("use a credential reference, not a secret value")
    feedback_enabled = row.get('feedback_enabled', False)
    if type(feedback_enabled) is not bool:
        raise ValueError('feedback_enabled must be bool')
    interactive_approvals = row.get('interactive_approvals', False)
    if type(interactive_approvals) is not bool:
        raise ValueError('interactive_approvals must be bool')
    workspace = resolve(row["workspace"]) if "workspace" in row else None
    display_name = row.get("display_name")
    if display_name is not None and (not isinstance(display_name, str) or not display_name.strip()):
        raise ValueError("display_name must be a non-empty string")
    dm_enabled = row.get("dm_enabled", True)
    if type(dm_enabled) is not bool:
        raise ValueError("dm_enabled must be bool")
    strict_workspace_fence = row.get("strict_workspace_fence", False)
    if type(strict_workspace_fence) is not bool:
        raise ValueError("strict_workspace_fence must be bool")
    engine = row.get("engine", "codex")
    if engine not in {"codex", "agy", "claude"}:
        raise ValueError("engine must be 'codex', 'agy', or 'claude'")
    users = row.get("allowed_users", [])
    if not isinstance(users, list) or any(not isinstance(u, str) or not u.startswith("ou_") or u == "all" for u in users):
        raise ValueError("authorized users require concrete application-scoped open IDs")
    raw_bnames = row.get("binding_names")
    if raw_bnames is not None:
        if not isinstance(raw_bnames, dict) or any(
            not isinstance(k, str) or not isinstance(v, str) or not v.strip()
            for k, v in raw_bnames.items()
        ):
            raise ValueError("binding_names must be a mapping of alias -> display name")
        binding_names = {k: v.strip() for k, v in raw_bnames.items()}
    else:
        binding_names = None
    collab_style = row.get("collab_style", "natural")
    if collab_style not in {"clean", "natural", "tagged", "protocol"}:
        raise ValueError("collab_style must be 'clean', 'natural', 'tagged', or 'protocol'")
    max_group_relays = row.get("max_group_relays", 10)
    if type(max_group_relays) is not int or max_group_relays < 1:
        raise ValueError("max_group_relays must be a positive integer")
    return RuntimeConfig(Endpoint(agent, row["app_id"], row["chat_id"], row["bindings"],
                                  app_bindings=row.get("binding_app_ids")),
                         resolve(row["state"]), resolve(row["credential_file"]), row["credential_prefix"],
                         mode, frozenset(users), resolve(row.get("codex_home", "~/.codex")),
                         resolve(row.get("hermes_home", "~/.hermes")),
                         resolve(row.get("hermes_source", "~/.hermes/hermes-agent")),
                         feedback_enabled, interactive_approvals, workspace,
                         display_name.strip() if display_name else None, dm_enabled,
                         strict_workspace_fence, engine, binding_names, collab_style, max_group_relays)
