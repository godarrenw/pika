"""Register Feishu WebSocket handlers and silence non-actionable event types."""

from __future__ import annotations


IGNORED_P2_EVENT_REGISTRARS = (
    "register_p2_im_chat_access_event_bot_p2p_chat_entered_v1",
    "register_p2_im_message_message_read_v1",
    "register_p2_im_message_reaction_deleted_v1",
    "register_p2_im_chat_updated_v1",
    "register_p2_im_chat_disbanded_v1",
    "register_p2_im_chat_member_bot_added_v1",
    "register_p2_im_chat_member_bot_deleted_v1",
    "register_p2_im_chat_member_user_added_v1",
    "register_p2_im_chat_member_user_deleted_v1",
    "register_p2_im_chat_member_user_withdrawn_v1",
)


class _QuietUnregisteredEventHandler:
    """Wrap lark_oapi EventDispatcherHandler to ignore unregistered non-callback events."""

    def __init__(self, inner):
        self._inner = inner

    def _dispatch(self, method_name, *args, **kwargs):
        try:
            return getattr(self._inner, method_name)(*args, **kwargs)
        except Exception as exc:
            if str(exc).startswith("processor not found, type:"):
                return None
            raise

    def do_without_validation(self, *args, **kwargs):
        return self._dispatch("do_without_validation", *args, **kwargs)

    def _do_without_validation(self, *args, **kwargs):
        return self._dispatch("_do_without_validation", *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._inner, name)


def _ignore(_data):
    return None


def build_event_handler(
    lark_module,
    *,
    on_message,
    on_recalled,
    on_card_action,
    on_reaction,
    on_menu,
    doc_comment_event,
    on_doc_comment,
    on_ignore=None,
):
    """Build lark_oapi event handler with explicit no-op registrations and fallback suppression."""
    ignore_fn = on_ignore or _ignore
    builder = lark_module.EventDispatcherHandler.builder("", "")
    builder = builder.register_p2_im_message_receive_v1(on_message)
    builder = builder.register_p2_im_message_recalled_v1(on_recalled)
    builder = builder.register_p2_card_action_trigger(on_card_action)
    builder = builder.register_p2_im_message_reaction_created_v1(on_reaction)
    builder = builder.register_p2_application_bot_menu_v6(on_menu)
    builder = builder.register_p2_customized_event(doc_comment_event, on_doc_comment)
    for method in IGNORED_P2_EVENT_REGISTRARS:
        register = getattr(builder, method, None)
        if callable(register):
            builder = register(ignore_fn)
    return _QuietUnregisteredEventHandler(builder.build())
