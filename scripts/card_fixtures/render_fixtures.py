"""Build Pika's offline desktop and mobile card gallery.

Run with Python 3.13, then open .cache/card-fixtures/index.html. Each JSON file
is the builder's wire payload. The HTML approximates the client layout and its
buttons are inert. Pass --shot to also capture the two widths for each card.
"""

import argparse
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "feishu-bridge"))
if not __package__:
    sys.path.insert(0, str(ROOT))

import control_cards
from scripts.card_fixtures.card_preview import preview_page
from scripts.card_fixtures.validate_card import validate_card
from tools import approval_cards, inbox_cards


def build_fixtures():
    """Only call presentation builders. These inputs stand in for already-fetched rows."""
    draft = "排版样张已更新，请在评审前查看新版图例。\n如有修改，请在话题中标记对应页码。"
    inbox = {
        "card_id": "fixture-inbox",
        "nonce": "fixture-inbox-nonce",
        "revision": 3,
        "status": "active",
        "card_kind": "takeover",
        "title": "样张评审",
        "summary": "**待办** · 核对移动端图例，汇总修改意见。",
    }
    proposal = {
        "proposal_id": "fixture-proposal",
        "nonce": "fixture-approval-nonce",
        "target_kind": "feishu_group",
        "target_id": "fixture-group",
        "target_name": "样张评审组",
        "title": "确认评审通知",
        "summary": "图例更新已整理，可发给评审组核对。",
        "draft_text": draft,
    }
    event = {**proposal, "card_kind": "send_draft"}
    return {
        "control-panel": control_cards.build_control_panel_card(
            scope="本地样张话题", tasks=[{"where": "评审", "title": "核对图例"}]
        ),
        "control-progress": control_cards.build_collapsible_progress_card(
            "评审进度", "正在核对图例和页码。", ["已读取样张", "正在整理修改意见"], model_label="Orca", elapsed_sec=4.5
        ),
        "control-edit-draft": control_cards.build_editable_draft_card(
            inbox["card_id"],
            proposal["target_name"],
            "核对通知后提交。",
            draft,
            nonce=inbox["nonce"],
            revision=inbox["revision"],
            editing=True,
        ),
        "control-risk-approval": control_cards.build_high_risk_approval_card(
            "fixture-approval", "发布样张", "将更新评审版本。", "样张评审组", nonce="fixture-risk-nonce"
        ),
        "inbox-active": inbox_cards.build_card(inbox),
        "inbox-draft": inbox_cards.build_card(
            {**inbox, "card_kind": "send_draft", "events_json": json.dumps([event], ensure_ascii=False)}
        ),
        "inbox-resolved": inbox_cards.build_card({**inbox, "status": "self_resolved"}),
        "approval-pending": approval_cards.build_approval_card(proposal),
        "approval-executed": approval_cards.build_approval_card({**proposal, "status": "executed"}),
    }


def render_fixtures(output):
    cards = build_fixtures()
    errors = [f"{key}: {issue}" for key, card in cards.items() for issue in validate_card(card)]
    if errors:
        raise ValueError("\n".join(errors))
    page = preview_page(cards)
    output.mkdir(parents=True, exist_ok=True)
    # Stage complete files before publishing them. The gallery links to JSON, so publish it last.
    with TemporaryDirectory(dir=output) as staging:
        staged = Path(staging)
        for key, card in cards.items():
            (staged / f"{key}.json").write_text(json.dumps(card, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        index = staged / "index.html"
        index.write_text(page, encoding="utf-8")
        for key in cards:
            (staged / f"{key}.json").replace(output / f"{key}.json")
        index.replace(output / index.name)
    return list(cards)


def capture_previews(output, ids):
    try:
        from playwright.sync_api import Error, sync_playwright
    except ImportError:
        print("PNG capture skipped: Playwright is unavailable.", file=sys.stderr)
        return
    with sync_playwright() as playwright:
        # Some developer machines only have a system Chrome. Never install a browser here.
        for channel in (None, "chrome"):
            try:
                browser = playwright.chromium.launch(channel=channel, timeout=10_000)
            except Error:
                continue
            break
        else:
            print("PNG capture skipped: no launchable Chromium or Chrome.", file=sys.stderr)
            return
        try:
            page = browser.new_page(viewport={"width": 1440, "height": 960}, offline=True)
            url = (output / "index.html").resolve().as_uri()
            for key in ids:
                page.goto(f"{url}#{key}", timeout=10_000)
                page.locator(f"#{key}").screenshot(path=output / f"{key}.png", timeout=10_000)
        finally:
            browser.close()
    print(f"Wrote {len(ids)} PNG previews to {output}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / ".cache/card-fixtures", help="output directory")
    parser.add_argument("--shot", action="store_true", help="capture a PNG per fixture with local Playwright/Chromium")
    args = parser.parse_args(argv)
    try:
        ids = render_fixtures(args.output)
        print(f"Validated {len(ids)} fixtures: {', '.join(ids)}")
        print(args.output / "index.html")
        if args.shot:
            capture_previews(args.output, ids)
    except (OSError, ValueError) as exc:
        sys.exit(f"Card fixtures failed: {exc}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
