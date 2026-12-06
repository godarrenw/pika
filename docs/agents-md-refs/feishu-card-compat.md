# Feishu card compatibility

- Build Card 2.0 envelopes with `schema: "2.0"`, `body.elements`, and the shared
  `feishu_card.card_config()`. It sets compact width and enables updates for
  all recipients. Use `card_header` and `button_row` for short titles and rows
  of one to three buttons.
- Use `callback_button` for interactive buttons. Put a JSON object with string
  keys in `behaviors[0].value`. Keep action names and value types accepted by
  the existing handler so previously posted cards can still be clicked.
- For changes to an inbox action, replay a fixture with the expected operator,
  chat, message, and nonce. Also exercise a stale or duplicate click and assert
  that it produces no second delivery.
- Pass generated Markdown through `sanitize_for_feishu_card`. Exercise the
  plain-text fallback separately if delivery changes.
- Run `pytest feishu-bridge/test_slash_router.py tools/test_inbox_cards.py` to
  check the outgoing payload. For callback dispatch and replay, run
  `pytest feishu-bridge/test_stage3_integration.py`. A payload assertion covers
  the wire format. For layout changes, record which client actually displayed it.
