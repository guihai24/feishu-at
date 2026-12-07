"""Dynamic Codex model catalog: queries real upstream `{base_url}/models` and enriches with Codex `model/list`."""
import json
import logging
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import time
import tomllib

from .codex_approval_protocol import ApprovalProtocol
from .codex_card_runner import DEFAULT_CLI, _build_child_env, _copy_private_auth, _stop_child_group
from .codex_probe import prepare_config

logger = logging.getLogger(__name__)

DEFAULT_EFFORTS = ("low", "medium", "high")
_RESPONSES_MODEL_PREFIXES = ("gpt-", "o1", "o3", "o4", "codex")


def _read_provider_config(original_home: Path) -> dict:
    orig = Path(original_home).expanduser()
    cfg_path = orig / "config.toml"
    auth_path = orig / "auth.json"
    info = {
        "model": "gpt-6.1-sol",
        "provider_id": "openai",
        "base_url": None,
        "wire_api": "responses",
        "api_key": None,
    }
    if not cfg_path.exists():
        return info
    try:
        cfg = tomllib.loads(cfg_path.read_text(encoding="utf-8"))
        if isinstance(cfg.get("model"), str) and cfg["model"].strip():
            info["model"] = cfg["model"].strip()
        pid = cfg.get("model_provider", "openai")
        info["provider_id"] = pid
        prov = (cfg.get("model_providers") or {}).get(pid, {})
        if isinstance(prov, dict):
            if isinstance(prov.get("base_url"), str) and prov["base_url"].strip():
                info["base_url"] = prov["base_url"].strip().rstrip("/")
            if isinstance(prov.get("wire_api"), str) and prov["wire_api"].strip():
                info["wire_api"] = prov["wire_api"].strip()
            env_key = prov.get("env_key") or "OPENAI_API_KEY"
            if auth_path.exists():
                auth = json.loads(auth_path.read_text(encoding="utf-8"))
                info["api_key"] = auth.get(env_key) or auth.get("OPENAI_API_KEY")
    except Exception:
        pass
    return info


def _fallback_default_model(original_home: Path) -> list[dict]:
    info = _read_provider_config(original_home)
    model_id = info["model"]
    return [{
        "id": model_id,
        "display_name": model_id,
        "is_default": True,
        "efforts": list(DEFAULT_EFFORTS),
    }]


def fetch_upstream_model_ids(base_url: str, api_key: str | None, *, timeout: float = 10.0) -> list[str] | None:
    """Query the configured provider's real `GET {base_url}/models` endpoint."""
    import requests

    headers = {"Connection": "close"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    url = f"{base_url.rstrip('/')}/models"
    for attempt in range(1, 4):
        try:
            resp = requests.get(url, headers=headers, timeout=timeout)
            if resp.status_code != 200:
                return None
            data = resp.json()
            items = data.get("data") if isinstance(data, dict) else None
            if not isinstance(items, list):
                return None
            ids = [
                m["id"].strip()
                for m in items
                if isinstance(m, dict) and isinstance(m.get("id"), str) and m["id"].strip()
            ]
            return ids
        except Exception:
            if attempt == 3:
                return None
            time.sleep(0.5 * attempt)
    return None


def _is_codex_compatible_id(model_id: str, codex_known_ids: set[str], wire_api: str) -> bool:
    low = model_id.lower()
    if low.endswith("-cc-format"):
        return False
    if model_id in codex_known_ids:
        return True
    if wire_api == "responses":
        return any(low.startswith(pref) for pref in _RESPONSES_MODEL_PREFIXES)
    return True


def _fetch_codex_cli_metadata(original_home: Path, *, cli_path: str = DEFAULT_CLI, timeout: float = 15.0) -> list[dict]:
    """Query local `codex app-server` `model/list` for display names & supported reasoning efforts."""
    orig = Path(original_home).expanduser()
    if not (orig / "config.toml").exists():
        return []
    with tempfile.TemporaryDirectory(prefix="fac-models-") as td:
        root = Path(td)
        prepare_config(root, orig)
        home = root / "codex-home"
        _copy_private_auth(home, orig)
        env = {**os.environ, **_build_child_env(home, orig)}
        child = subprocess.Popen(
            [cli_path, "app-server", "--listen", "stdio://"],
            cwd=root,
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            bufsize=0,
        )
        proto = ApprovalProtocol(child.stdout, child.stdin, lambda _: None, lambda _: None)
        proto.start()
        try:
            proto.request(
                "initialize",
                {
                    "clientInfo": {"name": "fac_model_catalog", "version": "1"},
                    "capabilities": {"experimentalApi": False},
                },
                timeout=timeout,
            )
            proto.notify("initialized", {}, timeout=min(5.0, timeout))
            res = proto.request("model/list", {"limit": 50}, timeout=timeout)
            raw_items = res.get("data") or res.get("models") or []
            models: list[dict] = []
            for item in raw_items:
                if not isinstance(item, dict):
                    continue
                mid = item.get("id") or item.get("model")
                if not isinstance(mid, str) or not mid.strip():
                    continue
                efforts = [
                    e.get("reasoningEffort")
                    for e in (item.get("supportedReasoningEfforts") or [])
                    if isinstance(e, dict) and isinstance(e.get("reasoningEffort"), str)
                ]
                models.append({
                    "id": mid.strip(),
                    "display_name": str(item.get("displayName") or mid).strip(),
                    "is_default": bool(item.get("isDefault", False)),
                    "efforts": efforts or list(DEFAULT_EFFORTS),
                })
            return models
        finally:
            proto.close()
            _stop_child_group(child)
            for stream in (child.stdout, child.stdin):
                try:
                    stream.close()
                except OSError:
                    pass


def merge_provider_and_codex_models(
    *,
    configured_default: str,
    wire_api: str,
    upstream_ids: list[str] | None,
    codex_models: list[dict],
) -> list[dict]:
    """Prefer real upstream provider models when available, enriched with Codex CLI metadata."""
    meta_by_id = {m["id"]: m for m in codex_models}
    codex_known_ids = set(meta_by_id)

    if upstream_ids:
        compatible = [
            mid for mid in upstream_ids if _is_codex_compatible_id(mid, codex_known_ids, wire_api)
        ]
        # Preserve configured default first if present (or ensure it is selectable).
        ordered: list[str] = []
        if configured_default:
            ordered.append(configured_default)
        for mid in compatible:
            if mid not in ordered:
                ordered.append(mid)
        result = []
        for mid in ordered:
            meta = meta_by_id.get(mid)
            result.append({
                "id": mid,
                "display_name": meta["display_name"] if meta else mid,
                "is_default": mid == configured_default,
                "efforts": list(meta["efforts"]) if meta else list(DEFAULT_EFFORTS),
            })
        return result

    if codex_models:
        result = []
        for m in codex_models:
            result.append({
                **m,
                "is_default": m["id"] == configured_default if configured_default else m.get("is_default", False),
            })
        return result

    return [{
        "id": configured_default or "gpt-6.1-sol",
        "display_name": configured_default or "gpt-6.1-sol",
        "is_default": True,
        "efforts": list(DEFAULT_EFFORTS),
    }]


def fetch_codex_models(
    original_home: Path,
    *,
    cli_path: str = DEFAULT_CLI,
    timeout: float = 15.0,
) -> list[dict]:
    """Fetch real available models from the configured provider + Codex metadata."""
    info = _read_provider_config(original_home)
    upstream_ids = None
    if info["base_url"]:
        upstream_ids = fetch_upstream_model_ids(info["base_url"], info["api_key"], timeout=min(10.0, timeout))
    try:
        codex_models = _fetch_codex_cli_metadata(original_home, cli_path=cli_path, timeout=timeout)
    except Exception:
        codex_models = []
    return merge_provider_and_codex_models(
        configured_default=info["model"],
        wire_api=info["wire_api"],
        upstream_ids=upstream_ids,
        codex_models=codex_models,
    )


class ModelCatalog:
    """Thread-safe cached model catalog with background warm-up and lookup helpers."""

    def __init__(self, original_home: Path, *, cli_path: str = DEFAULT_CLI, fetcher=None):
        self.original_home = Path(original_home).expanduser()
        self.cli_path = cli_path
        self._fetcher = fetcher or (lambda: fetch_codex_models(self.original_home, cli_path=self.cli_path))
        self._lock = threading.Lock()
        self._models: list[dict] | None = None

    def warm_async(self) -> None:
        threading.Thread(target=self.refresh, name="codex-model-catalog", daemon=True).start()

    def refresh(self) -> list[dict]:
        try:
            items = self._fetcher()
        except Exception as exc:
            logger.warning("Failed to fetch Codex model catalog (%s); using fallback", type(exc).__name__)
            items = _fallback_default_model(self.original_home)
        if not items:
            items = _fallback_default_model(self.original_home)
        with self._lock:
            self._models = list(items)
            return list(self._models)

    def list_models(self) -> list[dict]:
        with self._lock:
            if self._models is not None:
                return list(self._models)
        return self.refresh()

    def get(self, model_id: str) -> dict | None:
        key = (model_id or "").strip().lower()
        for item in self.list_models():
            if item["id"].lower() == key or item["display_name"].lower() == key:
                return item
        return None

    def find_by_index_or_id(self, token: str) -> dict | None:
        stripped = (token or "").strip()
        if not stripped:
            return None
        models = self.list_models()
        if stripped.isdigit():
            idx = int(stripped)
            if 1 <= idx <= len(models):
                return models[idx - 1]
            return None
        return self.get(stripped)
