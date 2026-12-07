"""Application-scoped identities provisioned by the operator, never the model."""
from dataclasses import dataclass
import re
from types import MappingProxyType
from typing import Mapping


@dataclass(frozen=True)
class Endpoint:
    agent: str
    app_id: str
    chat_id: str
    bindings: Mapping[str, str]
    app_bindings: Mapping[str, str] | None = None

    def __post_init__(self):
        identities = dict(self.bindings)
        if not self.agent or not self.app_id or not self.chat_id or self.agent not in identities:
            raise ValueError("incomplete endpoint")
        if any(not isinstance(v, str) or not v or v == "all" for v in identities.values()):
            raise ValueError("concrete native identities required")
        if len(set(identities.values())) != len(identities):
            raise ValueError("ambiguous native identity")
        apps = self.app_bindings
        if apps is not None:
            if not isinstance(apps, (dict, MappingProxyType)) or any(
                not isinstance(alias, str) or not alias.strip() or alias == "all"
                or not isinstance(app, str) or re.fullmatch(r"cli_[A-Za-z0-9_]+", app) is None
                for alias, app in apps.items()
            ):
                raise ValueError("application bindings require concrete aliases and global cli_ app IDs")
            if self.agent in apps and apps[self.agent] != self.app_id:
                raise ValueError("self application binding mismatch")
        app_identities = {self.agent: self.app_id, **(apps or {})}
        object.__setattr__(self, "bindings", MappingProxyType(identities))
        object.__setattr__(self, "app_bindings", MappingProxyType(app_identities))

    @property
    def scope(self):
        return f"{self.app_id}:{self.chat_id}"


class Roster:
    def __init__(self, endpoints):
        self._endpoints = {e.agent: e for e in endpoints}
        if len(self._endpoints) != len(endpoints):
            raise ValueError("duplicate agent endpoint")

    def endpoint(self, agent):
        try:
            return self._endpoints[agent]
        except KeyError as exc:
            raise ValueError("unregistered agent") from exc
