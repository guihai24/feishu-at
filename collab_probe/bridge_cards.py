"""Pure-stdlib Feishu Schema 1.0 generic decision card builders for `feishu-at bridge`."""
from __future__ import annotations

from typing import Any, Sequence

VALID_BUTTON_STYLES = frozenset({"default", "primary", "danger"})
VALID_HEADER_TEMPLATES = frozenset({"blue", "orange", "green", "red", "grey", "wathet", "turquoise", "indigo"})


def parse_option_spec(raw: Any, *, index: int = 0) -> dict[str, str]:
    """Parse a CLI or API option specification into `{label, value, style}`."""
    if isinstance(raw, dict):
        label = str(raw.get("label") or raw.get("text") or raw.get("value") or "").strip()
        value = str(raw.get("value") or label).strip()
        style = str(raw.get("style") or raw.get("type") or "default").strip().lower()
        if style not in VALID_BUTTON_STYLES:
            style = "default"
        if not label:
            raise ValueError(f"option[{index}] label must be non-empty")
        return {"label": label[:40], "value": value[:64], "style": style}

    text = str(raw or "").strip()
    if not text:
        raise ValueError(f"option[{index}] must be non-empty")
    style = "default"
    for suffix in (":primary", ":danger", ":default"):
        if text.lower().endswith(suffix):
            style = suffix[1:]
            text = text[: -len(suffix)].strip()
            break
    if "=" in text and "|" not in text and not text.startswith("http"):
        # Support "value=label" only when value is a short ASCII identifier
        left, right = text.split("=", 1)
        if left.strip().isascii() and left.strip().replace("_", "").replace("-", "").isalnum() and right.strip():
            return {"label": right.strip()[:40], "value": left.strip()[:64], "style": style}
    return {"label": text[:40], "value": text[:64], "style": style}


def normalize_options(options: Sequence[Any]) -> list[dict[str, str]]:
    if not options or len(options) > 6:
        raise ValueError("options must contain between 1 and 6 items")
    out = [parse_option_spec(opt, index=i) for i, opt in enumerate(options)]
    # Default first option to primary if none explicitly styled
    if all(o["style"] == "default" for o in out):
        out[0]["style"] = "primary"
    return out


def build_decision_card(
    *,
    card_id: str,
    title: str,
    body: str,
    options: Sequence[dict[str, str]],
    template: str = "blue",
    fallback_hint: bool = True,
) -> dict[str, Any]:
    """Build a Feishu Schema 1.0 interactive decision card with clickable option buttons."""
    hdr_tpl = template if template in VALID_HEADER_TEMPLATES else "blue"
    clean_title = (title or "请确认下一步操作").strip()[:80]
    clean_body = (body or "").strip()
    actions: list[dict[str, Any]] = []
    for idx, opt in enumerate(options):
        actions.append(
            {
                "tag": "button",
                "text": {"tag": "plain_text", "content": opt["label"]},
                "type": opt["style"] if opt["style"] in VALID_BUTTON_STYLES else "default",
                "value": {
                    "kind": "bridge_decision",
                    "card_id": card_id,
                    "option_index": idx,
                    "option_value": opt["value"],
                    "option_label": opt["label"],
                },
            }
        )

    elements: list[dict[str, Any]] = [
        {"tag": "div", "text": {"tag": "lark_md", "content": clean_body or clean_title}},
        {"tag": "action", "actions": actions},
    ]
    if fallback_hint:
        labels = " / ".join(f"「{o['label']}」" for o in options[:4])
        elements.append(
            {
                "tag": "note",
                "elements": [
                    {
                        "tag": "plain_text",
                        "content": f"仅授权本人可点击；若按钮无法点击，可直接回复 {labels} 替代。",
                    }
                ],
            }
        )

    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": hdr_tpl,
            "title": {"tag": "plain_text", "content": clean_title},
        },
        "elements": elements,
    }


def build_resolved_decision_card(
    *,
    title: str,
    body: str,
    chosen_label: str,
    resolution: str = "clicked",
    template: str = "green",
) -> dict[str, Any]:
    """Build a collapsed Feishu Schema 1.0 card (no buttons) after a decision is recorded."""
    hdr_tpl = template if template in VALID_HEADER_TEMPLATES else "green"
    clean_title = (title or "决策已处理").strip()[:80]
    status_line = (
        f"**已选择**：{chosen_label}"
        if resolution == "clicked"
        else f"**已通过文字/宿主确认**：{chosen_label}"
    )
    parts = [p for p in ((body or "").strip(), "---", status_line) if p]
    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": hdr_tpl,
            "title": {"tag": "plain_text", "content": f"{clean_title}（已处理）"},
        },
        "elements": [
            {"tag": "div", "text": {"tag": "lark_md", "content": "\n".join(parts)}},
        ],
    }
