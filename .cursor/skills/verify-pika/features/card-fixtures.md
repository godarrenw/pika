# Card fixture gallery

Card fixture gallery renders Pika's Feishu Card 2.0 builders using synthetic inputs, validates schema and size limits with `validate_card`, and writes an offline desktop/mobile HTML preview plus per-card JSON payloads.

## Sub-features

- `fixture-render` builds all 9 representative control, inbox, and approval cards from synthetic payloads.
- `fixture-validate` verifies Card 2.0 schema, header/title constraints, `update_multi=True`, element cap (`<= 200`), and compact UTF-8 size (`<= 28 KiB`).
- `fixture-test-suite` runs the automated card fixture regression suite in an isolated interpreter.

## How to get to it (user POV)

- Run `python3 scripts/card_fixtures/render_fixtures.py --output <dir>` to generate the HTML gallery and JSON wire payloads.
- Run `python3 -m pytest scripts/card_fixtures/test_card_fixtures.py` to execute fixture validation and isolation tests.

## Driving it with pika-verify-sandbox.sh

Preconditions:

- `$SANDBOX` is initialized and `pika-verify-sandbox.sh doctor "$SANDBOX"` returned exit code `0`.

- **Render and validate gallery.** Generate card artifacts directly into `$EVIDENCE/cards` (must be fresh/empty). Run `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh run "$SANDBOX" --proof "$EVIDENCE/render-cards" -- python3 scripts/card_fixtures/render_fixtures.py --output "$EVIDENCE/cards"`. Exit code `0` prints all 9 rendered fixture keys, records `.stdout`/`.stderr`/`.exit`, and writes `index.html` plus 9 `.json` files. If this step exits non-zero, stop immediately and inspect `$EVIDENCE/render-cards.stderr` and `$EVIDENCE/render-cards.exit`; do not run the re-validation step below.
- **Re-validate wire payloads independently.** Only after rendering exits `0`, run `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh run "$SANDBOX" --proof "$EVIDENCE/validate-cards" -- python3 -c 'import json, pathlib, sys; sys.path.insert(0, "."); from scripts.card_fixtures.validate_card import validate_card; cards=sorted(pathlib.Path(sys.argv[1]).glob("*.json")); errs=[f"{p.name}: {e}" for p in cards for e in validate_card(json.loads(p.read_text(encoding="utf-8")))]; print(f"validated {len(cards)} cards, errors={len(errs)}"); raise SystemExit(0 if len(cards)==9 and not errs else 1)' "$EVIDENCE/cards"`. Exit code `0` confirms 9 cards with 0 validation errors.
- **Run fixture suite.** Run `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh run "$SANDBOX" --proof "$EVIDENCE/card-fixtures-pytest" -- python3 -m pytest scripts/card_fixtures/test_card_fixtures.py`. Exit code `0` confirms all fixture tests pass.

## Gotchas

- Pass `--output "$EVIDENCE/cards"` explicitly; without `--output`, `render_fixtures.py` writes into `.cache/card-fixtures` inside the checkout.
- Passing `--shot` uses Playwright if available; on machines without Playwright or Chromium it prints a warning to stderr and skips PNG capture while keeping JSON/HTML generation intact.
