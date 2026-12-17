"""飞书 / Lark 渠道适配器（ADR-0043）：protobuf 帧编解码、分片重组、Token 刷新、WS 长连接与完整入出站链路。"""

from __future__ import annotations

import json
import re
import threading
import time
import urllib.parse
from typing import Any

import pytest
from sqlalchemy import select

from awb_cp.team import channel_dingtalk as dt
from awb_cp.team import channel_engine as ce
from awb_cp.team import channel_feishu as fs
from awb_cp.team import channels as ch
from awb_cp.team import models as tm
from test_team_channels import _env, api, finish, setup  # noqa: F401 - _env 是 autouse fixture

PNG = b"\x89PNG\r\n\x1a\n" + b"\0" * 32
PDF = b"%PDF-1.4\nhello"


class FakeFeishu:
    """拦截全部飞书 HTTP OpenAPI 调用，记录发送内容、表情与上传结果。"""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict[str, Any] | bytes | None]] = []
        self.bot_open_id = "ou_bot_1"
        self.bot_union_id = "on_bot_1"
        self.bot_name = "小飞"
        self.token_ok = True
        self.token_expire_once = False
        self.parent_messages: dict[str, list[dict[str, Any]]] = {}
        self.chat_messages: dict[str, list[dict[str, Any]]] = {}
        self.list_messages_error: tuple[int, int, str] | None = None
        self.reply_error_code = 0
        self.image_upload_error: tuple[int, int, str] | None = None
        self.users = {"ou_alice": "Alice 飞书", "ou_bob": "Bob"}
        self.chats = {"oc_g1": "研发测试群"}
        self.reactions: dict[str, list[dict[str, Any]]] = {}
        self.patches: list[tuple[str, dict[str, Any]]] = []
        self._msg_seq = 0
        self._token_seq = 0

    def __call__(
        self,
        url: str,
        method: str,
        headers: dict[str, str],
        body: bytes | None,
        _timeout: float,
    ) -> tuple[int, dict[str, str], bytes]:
        path = url.removeprefix(fs.DEFAULT_API_BASE).removeprefix(fs.LARK_API_BASE)
        if isinstance(body, bytes) and headers.get("Content-Type", "").startswith("application/json"):
            parsed_body: Any = json.loads(body.decode("utf-8"))
        else:
            parsed_body = body
        self.calls.append((method, path, parsed_body))

        if path == "/open-apis/auth/v3/tenant_access_token/internal":
            if not self.token_ok:
                return 400, {"content-type": "application/json"}, json.dumps(
                    {"code": 10003, "msg": "invalid app_secret"}
                ).encode()
            self._token_seq += 1
            return 200, {"content-type": "application/json"}, json.dumps(
                {"code": 0, "tenant_access_token": f"t-fs-{self._token_seq}", "expire": 7200}
            ).encode()

        if self.token_expire_once:
            self.token_expire_once = False
            return 400, {"content-type": "application/json"}, json.dumps(
                {"code": 99991663, "msg": "tenant_access_token invalid"}
            ).encode()

        if path == "/open-apis/bot/v3/info":
            return 200, {"content-type": "application/json"}, json.dumps(
                {"code": 0, "bot": {"open_id": self.bot_open_id, "app_name": self.bot_name}}
            ).encode()

        if path.startswith("/open-apis/contact/v3/users/batch"):
            items = [{"open_id": k, "name": v} for k, v in self.users.items()]
            return 200, {"content-type": "application/json"}, json.dumps(
                {"code": 0, "data": {"items": items}}
            ).encode()

        if path.startswith("/open-apis/contact/v3/users/"):
            return 200, {"content-type": "application/json"}, json.dumps(
                {"code": 0, "data": {"user": {"union_id": self.bot_union_id}}}
            ).encode()

        if path.startswith("/open-apis/im/v1/chats/"):
            cid = path.rsplit("/", 1)[-1]
            return 200, {"content-type": "application/json"}, json.dumps(
                {"code": 0, "data": {"name": self.chats.get(cid, "")}}
            ).encode()

        if "/resources/" in path:
            if "img_bad" in path:
                return 200, {"content-type": "application/json"}, json.dumps(
                    {"code": 234001, "msg": "resource missing"}
                ).encode()
            if "file_" in path:
                return 200, {
                    "content-type": "application/pdf",
                    "content-disposition": 'attachment; filename="spec.pdf"',
                }, PDF
            return 200, {"content-type": "image/png"}, PNG

        if path == "/open-apis/im/v1/images" and method == "POST":
            if self.image_upload_error is not None:
                st, code, msg = self.image_upload_error
                return st, {"content-type": "application/json"}, json.dumps({"code": code, "msg": msg}).encode()
            return 200, {"content-type": "application/json"}, json.dumps(
                {"code": 0, "data": {"image_key": "img_up_1"}}
            ).encode()

        if path == "/open-apis/im/v1/files" and method == "POST":
            return 200, {"content-type": "application/json"}, json.dumps(
                {"code": 0, "data": {"file_key": "file_up_1"}}
            ).encode()

        if path.startswith("/open-apis/im/v1/messages/") and "/reactions" in path:
            parts = path.split("/")
            mid = parts[5]
            if method == "POST":
                rid = f"react-{len(self.reactions.get(mid, [])) + 1}"
                self.reactions.setdefault(mid, []).append(
                    {"reaction_id": rid, "operator": {"operator_type": "app", "operator_id": "cli_1"},
                     "reaction_type": {"emoji_type": "Typing"}}
                )
                return 200, {"content-type": "application/json"}, json.dumps(
                    {"code": 0, "data": {"reaction_id": rid}}
                ).encode()
            if method == "DELETE":
                rid = parts[-1]
                self.reactions[mid] = [r for r in self.reactions.get(mid, []) if r["reaction_id"] != rid]
                return 200, {"content-type": "application/json"}, json.dumps({"code": 0}).encode()
            return 200, {"content-type": "application/json"}, json.dumps(
                {"code": 0, "data": {"items": self.reactions.get(mid, []), "has_more": False}}
            ).encode()

        if (path == "/open-apis/im/v1/messages" or path.startswith("/open-apis/im/v1/messages?")) and method == "GET":
            if self.list_messages_error is not None:
                st, code, msg = self.list_messages_error
                return st, {"content-type": "application/json"}, json.dumps({"code": code, "msg": msg}).encode()
            qs = urllib.parse.parse_qs(path.split("?", 1)[1] if "?" in path else "")
            cid = (qs.get("container_id") or [""])[0]
            page_size = int((qs.get("page_size") or ["20"])[0])
            token = (qs.get("page_token") or [""])[0]
            offset = int(token.removeprefix("offset:")) if token.startswith("offset:") else 0
            items_all = list(self.chat_messages.get(cid, []))
            if (qs.get("sort_type") or ["ByCreateTimeAsc"])[0] == "ByCreateTimeDesc":
                items_all = list(reversed(items_all))
            page = items_all[offset : offset + page_size]
            next_offset = offset + len(page)
            has_more = next_offset < len(items_all)
            return 200, {"content-type": "application/json"}, json.dumps(
                {
                    "code": 0,
                    "data": {
                        "items": page,
                        "has_more": has_more,
                        "page_token": f"offset:{next_offset}" if has_more else "",
                    },
                }
            ).encode()

        if path.startswith("/open-apis/im/v1/messages/") and method == "GET":
            mid = path.split("/")[5].split("?", 1)[0]
            return 200, {"content-type": "application/json"}, json.dumps(
                {"code": 0, "data": {"items": self.parent_messages.get(mid, [])}}
            ).encode()

        if path.startswith("/open-apis/im/v1/messages/") and method == "PATCH":
            mid = path.split("/")[5].split("?", 1)[0]
            assert isinstance(parsed_body, dict)
            self.patches.append((mid, parsed_body))
            return 200, {"content-type": "application/json"}, json.dumps({"code": 0, "msg": "ok"}).encode()

        if path.startswith("/open-apis/im/v1/messages/") and path.endswith("/reply") and method == "POST":
            if self.reply_error_code:
                code = self.reply_error_code
                self.reply_error_code = 0
                return 400, {"content-type": "application/json"}, json.dumps({"code": code, "msg": "recalled"}).encode()
            self._msg_seq += 1
            src_mid = path.split("/")[5]
            data: dict[str, Any] = {"message_id": f"om_out_{self._msg_seq}"}
            if isinstance(parsed_body, dict) and parsed_body.get("reply_in_thread"):
                data["thread_id"] = f"omt_for_{src_mid}"
            return 200, {"content-type": "application/json"}, json.dumps(
                {"code": 0, "data": data}
            ).encode()

        if path.startswith("/open-apis/im/v1/messages") and method == "POST":
            self._msg_seq += 1
            return 200, {"content-type": "application/json"}, json.dumps(
                {"code": 0, "data": {"message_id": f"om_out_{self._msg_seq}"}}
            ).encode()

        return 404, {"content-type": "application/json"}, b"{}"

    def sent(self) -> list[dict[str, Any]]:
        out = []
        for method, path, body in self.calls:
            if method == "POST" and path.startswith("/open-apis/im/v1/messages") and "/reactions" not in path:
                assert isinstance(body, dict)
                out.append({"path": path, **body})
        return out


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> FakeFeishu:
    f = FakeFeishu()
    monkeypatch.setattr(fs, "http_request", f)
    fs._tokens.clear()
    fs._SLOTS.clear()
    fs._STATUS_CARDS.clear()
    return f


def _setup_feishu(fake: FakeFeishu) -> tuple[Any, fs.FeishuChannel]:
    x = setup()
    x.h.service.set_channel_settings({"feishu": True})
    x.feishu = api(
        x,
        "POST",
        f"/v1/employees/{x.emp}/channels",
        x.alice,
        {"channel_type": "feishu", "config": {"app_key": "cli_1", "app_secret": "sec_1"}},
    )["id"]
    engine = x.h.ctx.services["channels"]
    with x.h.ctx.session() as s:
        info = engine.supervisor.info(s.get(tm.TeamChannelInstallation, x.feishu))
    channel = fs.FeishuChannel(info, engine.handle)
    channel.bot_open_id = fake.bot_open_id
    channel.bot_union_id = fake.bot_union_id
    channel.bot_name = fake.bot_name
    return x, channel


def _event_payload(
    *,
    mid: str = "om_in_1",
    chat_id: str = "oc_p1",
    chat_type: str = "p2p",
    sender_open_id: str = "ou_alice",
    sender_type: str = "user",
    msg_type: str = "text",
    content: Any = None,
    mentions: list[dict[str, Any]] | None = None,
    parent_id: str = "",
    thread_id: str = "",
    root_id: str = "",
    create_time: str = "1700000000000",
) -> bytes:
    if content is None:
        content = json.dumps({"text": "你好"})
    elif not isinstance(content, str):
        content = json.dumps(content)
    return json.dumps(
        {
            "schema": "2.0",
            "header": {"event_type": "im.message.receive_v1", "event_id": f"evt_{mid}", "app_id": "cli_1"},
            "event": {
                "sender": {"sender_id": {"open_id": sender_open_id}, "sender_type": sender_type},
                "message": {
                    "message_id": mid,
                    "chat_id": chat_id,
                    "chat_type": chat_type,
                    "message_type": msg_type,
                    "content": content,
                    "mentions": mentions or [],
                    "parent_id": parent_id,
                    "thread_id": thread_id,
                    "root_id": root_id,
                    "create_time": create_time,
                },
            },
        }
    ).encode("utf-8")


# ---------------------------------------------------------------------------
# Protobuf Frame & 分片重组测试（Multica ws_frame_test / ws_chunk_assembler_test）
# ---------------------------------------------------------------------------


def test_frame_marshal_unconditional_wire_fields_and_roundtrip() -> None:
    empty = fs.Frame()
    wire = fs.marshal_frame(empty)
    # 必须无条件编码字段 1,2,3,4(varint 0) 与 6,7,9(空 bytes)；字段 8(payload=None) 不写出
    assert wire == b"\x08\x00\x10\x00\x18\x00 \x002\x00:\x00J\x00"
    decoded = fs.unmarshal_frame(wire)
    assert decoded == empty

    # 非 None 空 payload 必须写出 tag 0x42 + 0x00
    with_empty_payload = fs.Frame(payload=b"")
    wire_empty_p = fs.marshal_frame(with_empty_payload)
    assert b"B\x00" in wire_empty_p
    assert fs.unmarshal_frame(wire_empty_p).payload == b""

    # 含负数 service、headers 与 payload 的完整往返
    full = fs.Frame(
        seq_id=42,
        log_id=999,
        service=-1,
        method=fs.METHOD_DATA,
        headers=[fs.FrameHeader("type", "event"), fs.FrameHeader("message_id", "om_1")],
        payload_encoding="utf-8",
        payload_type="json",
        payload=b'{"ok":true}',
        log_id_new="log-abc",
    )
    roundtrip = fs.unmarshal_frame(fs.marshal_frame(full))
    assert roundtrip == full

    ack = fs.new_ack_frame(full, ok=True)
    assert ack.header_value("message_id") == "om_1"
    assert json.loads(ack.payload) == {"code": 200, "headers": None, "data": None}
    nack = fs.new_ack_frame(full, ok=False)
    assert json.loads(nack.payload)["code"] == 500


def test_chunk_assembler_out_of_order_and_ttl() -> None:
    now = [100.0]
    asm = fs.ChunkAssembler(ttl_sec=5.0, now=lambda: now[0])
    assert asm.admit("m1", 3, 2, b"C") == (None, False)
    assert asm.admit("m1", 3, 0, b"A") == (None, False)
    assert asm.admit("m1", 3, 0, b"A") == (None, False)  # 重复分片幂等覆盖
    assert asm.admit("m1", 4, 1, b"X") == (None, False)  # sum 不一致被拒
    assert asm.admit("m1", 3, 1, b"B") == (b"ABC", True)
    assert asm.pending_count() == 0

    # 超时条目懒回收
    assert asm.admit("stale", 2, 0, b"1") == (None, False)
    now[0] += 6.0
    assert asm.admit("fresh", 1, 0, b"ok") == (b"ok", True)
    assert asm.pending_count() == 0


# ---------------------------------------------------------------------------
# 开放平台 HTTP / Token 刷新与 Markdown 路由测试
# ---------------------------------------------------------------------------


def test_token_refresh_on_http_400_99991663(fake: FakeFeishu) -> None:
    fake.token_expire_once = True
    info = fs.get_bot_info("cli_1", "sec_1")
    assert info.open_id == "ou_bot_1" and info.union_id == "on_bot_1"
    token_calls = [c for c in fake.calls if c[1] == "/open-apis/auth/v3/tenant_access_token/internal"]
    assert len(token_calls) == 2


def test_markdown_detect_and_image_degradation() -> None:
    assert not fs.contains_markdown("你好，今天天气不错！")
    assert fs.contains_markdown("**加粗** 结论")
    assert fs.contains_markdown("```python\nprint(1)\n```")
    assert fs.contains_markdown("行内 `code` 片段")

    degraded = fs.markdown_image_links(
        "图 ![示例](https://example.com/a.png) 和 ![uploaded](img_v2_abc) 与 `![代码里](https://a.png)`"
    )
    assert "[示例](https://example.com/a.png)" in degraded and "![示例]" not in degraded
    assert "![uploaded](img_v2_abc)" in degraded
    assert "`![代码里](https://a.png)`" in degraded


def test_group_at_disambiguation_prefers_union_id() -> None:
    # 多机器人同群场景：mentions 中有另一个机器人的 open_id 恰好与当前机器人的 open_id 碰撞，但 union_id 不同
    mentions = [
        {"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_other_bot"}, "name": "别的机器人"},
        {"key": "@_user_2", "id": {"open_id": "ou_alias_x", "union_id": "on_bot_1"}, "name": "小飞"},
    ]
    assert fs.contains_mention(mentions, "ou_bot_1", "on_bot_1")
    assert not fs.contains_mention(mentions[:1], "ou_bot_1", "on_bot_1")
    cleaned = fs.resolve_mentions("@_user_2 帮我看一下 @_user_1 的输出", mentions, "ou_bot_1", "on_bot_1")
    assert cleaned == "帮我看一下 @别的机器人 的输出"


# ---------------------------------------------------------------------------
# 凭证校验、端到端通道流程、媒体收发、Typing 回执与管理端 RPC
# ---------------------------------------------------------------------------


def test_connect_validates_feishu_credentials(fake: FakeFeishu) -> None:
    x = setup()
    x.h.service.set_channel_settings({"feishu": True})
    fake.token_ok = False
    r = api(
        x,
        "POST",
        f"/v1/employees/{x.emp}/channels",
        x.alice,
        {"channel_type": "feishu", "config": {"app_key": "cli_1", "app_secret": "bad"}},
        status=400,
    )
    assert r["code"] == "team_channel_credentials_invalid"
    fake.token_ok = True
    inst = api(
        x,
        "POST",
        f"/v1/employees/{x.emp}/channels",
        x.alice,
        {"channel_type": "feishu", "config": {"app_id": "cli_1", "app_secret": "sec_1"}},
    )
    assert inst["channel_type"] == "feishu" and inst["config"] == {"app_key": "cli_1"}


def test_feishu_e2e_bind_group_reply_typing_quote_and_files(fake: FakeFeishu) -> None:
    x, channel = _setup_feishu(fake)

    # 1. 未绑定用户在群里 @ 机器人：不污染群会话，直接按 open_id 私发交互式绑定卡片
    ev_bind = _event_payload(
        mid="om_bind",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "@_user_1 hello"},
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
    )
    dec_bind = fs.decode_event(ev_bind, channel.info.id, channel.bot_open_id, channel.bot_union_id)
    assert dec_bind is not None and dec_bind.msg.addressed_to_bot
    channel.run_inbound({"decoded": dec_bind})

    bind_msg = fake.sent()[-1]
    assert "receive_id_type=open_id" in bind_msg["path"] and bind_msg["receive_id"] == "ou_alice"
    assert bind_msg["msg_type"] == "interactive"
    tok = re.search(r"token=([\w-]+)", bind_msg["content"]).group(1)
    assert x.h.client.post("/team/channel-bind", json={"token": tok, "username": "alice", "password": "pw-alice"}).status_code == 200

    # 2. 群里带引用回复 + post 富文本图片，测试懒下载、Typing 表情、话题线程回复与附件回传
    fake.parent_messages["om_parent"] = [
        {
            "message_id": "om_parent",
            "msg_type": "interactive",
            "sender": {"id": "ou_bob", "sender_type": "user"},
            "body": {"content": json.dumps({"schema": "2.0", "body": {"elements": [{"tag": "markdown", "content": "上文 **要点**"}]}})},
        }
    ]
    post_content = {
        "title": "问题反馈",
        "content": [[{"tag": "at", "user_id": "@_user_1"}, {"tag": "text", "text": " 请看图"}, {"tag": "img", "image_key": "img_in_1"}]],
    }
    ev_group = _event_payload(
        mid="om_g1",
        chat_id="oc_g1",
        chat_type="group",
        msg_type="post",
        content=post_content,
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
        parent_id="om_parent",
        thread_id="omt_1",
    )
    dec_g = fs.decode_event(ev_group, channel.info.id, channel.bot_open_id, channel.bot_union_id)
    assert dec_g is not None
    channel.run_inbound({"decoded": dec_g})

    # Typing reaction 已贴到用户消息上
    assert any(r["reaction_type"]["emoji_type"] == "Typing" for r in fake.reactions.get("om_g1", []))
    with x.h.ctx.session() as s:
        inst = s.get(tm.TeamChannelInstallation, x.feishu)
        group = s.get(tm.TeamChannelGroupPresence, (x.feishu, "oc_g1"))
        assert inst.bot_name == "小飞" and group.title == "研发测试群" and group.mention_count == 1
        user_msg = s.scalars(select(tm.TeamChatMessage).where(tm.TeamChatMessage.role == "user")
                             .order_by(tm.TeamChatMessage.created_at.desc())).first()
        assert "上文 **要点**" in user_msg.content and "问题反馈" in user_msg.content
        run = s.scalar(select(tm.TeamRun).where(tm.TeamRun.chat_id == user_msg.chat_id))

    # 模拟回复带出附件：先文字后文件
    from awb_cp.team.blobs import save_blob
    from awb_cp.team.core import iso

    with x.h.ctx.session() as s:
        blob = save_blob(s, x.h.ctx, space_id="tsp", filename="report.pdf", content_type="application/pdf", data=PDF,
                         created_by_type="employee", created_by_id=x.emp)
        assistant_msg = tm.TeamChatMessage(id="tcm_a1", chat_id=run.chat_id, role="assistant",
                                           content="看结果", run_id=run.id, created_at=iso())
        s.add(assistant_msg)
        s.flush()
        s.add(tm.TeamAttachment(id="ta_1", space_id="tsp", blob_id=blob.id, chat_message_id=assistant_msg.id,
                                run_id=run.id, uploader_type="employee", uploader_id=x.emp,
                                filename="report.pdf", content_type="application/pdf", size_bytes=len(PDF), created_at=iso()))

    finish(x, run.id, "**处理完成**\n- 已修复")
    sent = fake.sent()
    reply_card, sent_file = sent[-2], sent[-1]
    assert "/open-apis/im/v1/messages/om_g1/reply" in reply_card["path"]
    assert reply_card["reply_in_thread"] is True and reply_card["msg_type"] == "interactive"
    assert "<at id=ou_alice></at>" in reply_card["content"]
    assert sent_file["msg_type"] == "file" and "file_up_1" in sent_file["content"]
    # Typing reaction 已被撤回
    assert fake.reactions.get("om_g1") == []

    # 3. 验证 /reply 遇到 230011（原消息已撤回）时自动降级到直接发群，且 /issue 结果能回传
    ev_issue = _event_payload(
        mid="om_issue",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "@_user_1 /issue 修登录页\n详情见附件"},
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
    )
    fake.reply_error_code = 230011
    channel.run_inbound({"decoded": fs.decode_event(ev_issue, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    issue_ack = fake.sent()[-1]
    assert "receive_id_type=chat_id" in issue_ack["path"] and "✅ 已创建任务" in issue_ack["content"]


def test_ws_frame_dispatch_ping_pong_and_ack(fake: FakeFeishu) -> None:
    x, channel = _setup_feishu(fake)
    sent_frames: list[fs.Frame] = []
    ping_interval = [120.0]
    ping_wakeup = threading.Event()

    # 收到服务端 ping 帧 -> 立即回 pong 帧
    channel._handle_wire_frame(
        fs.marshal_frame(fs.new_ping_frame(77)),
        77,
        sent_frames.append,
        ping_interval,
        ping_wakeup,
    )
    assert sent_frames[-1].method == fs.METHOD_CONTROL and sent_frames[-1].header_value("type") == "pong"

    # 收到包含新 PingInterval 的 pong 帧 -> 唤醒心跳线程
    pong_srv = fs.Frame(method=fs.METHOD_CONTROL, service=77, headers=[fs.FrameHeader("type", "pong")],
                        payload=b'{"PingInterval":45}')
    channel._handle_wire_frame(fs.marshal_frame(pong_srv), 77, sent_frames.append, ping_interval, ping_wakeup)
    assert ping_interval[0] == 45.0 and ping_wakeup.is_set()

    # 未 @ 机器人的普通群聊 -> 回 200 ACK，不入群历史
    ev_plain_group = _event_payload(mid="om_idle", chat_id="oc_g1", chat_type="group", content={"text": "大家中午吃啥"})
    data_frame = fs.Frame(method=fs.METHOD_DATA, service=77, headers=[fs.FrameHeader("type", "event"), fs.FrameHeader("message_id", "om_idle")],
                          payload=ev_plain_group)
    channel._handle_wire_frame(fs.marshal_frame(data_frame), 77, sent_frames.append, ping_interval, ping_wakeup)
    time.sleep(0.1)
    assert json.loads(sent_frames[-1].payload)["code"] == 200


def test_admin_channel_installation_rpc_helpers(fake: FakeFeishu) -> None:
    x = setup()
    x.h.service.set_channel_settings({"feishu": True})
    listed = ch.admin_list_installations(x.h.ctx)
    assert "feishu" in listed["enabled_types"]
    assert any(e["id"] == x.emp for e in listed["employees"])

    created = ch.admin_connect_installation(
        x.h.ctx,
        x.emp,
        "feishu",
        {"app_key": "cli_admin", "app_secret": "sec_admin"},
    )
    assert created["channel_type"] == "feishu" and created["app_id"] == "cli_admin"

    listed2 = ch.admin_list_installations(x.h.ctx)
    assert any(i["id"] == created["id"] for i in listed2["installations"])

    ch.admin_disconnect_installation(x.h.ctx, created["id"])
    assert not any(i["id"] == created["id"] for i in ch.admin_list_installations(x.h.ctx)["installations"])


def test_lark_region_and_extra_behaviors(fake: FakeFeishu) -> None:
    x = setup()
    x.h.service.set_channel_settings({"feishu": True})
    urls: list[str] = []

    def tracking_http(
        url: str,
        method: str,
        headers: dict[str, str],
        body: bytes | None,
        timeout: float,
    ) -> tuple[int, dict[str, str], bytes]:
        urls.append(url)
        return fake(url, method, headers, body, timeout)

    old_req = fs.http_request
    fs.http_request = tracking_http
    try:
        created = ch.admin_connect_installation(
            x.h.ctx,
            x.emp,
            "feishu",
            {"app_key": "cli_lark", "app_secret": "sec_lark", "region": "lark"},
        )
        assert created["config"] == {"app_key": "cli_lark", "region": "lark"}
        assert any(u.startswith("https://open.larksuite.com/") for u in urls)

        engine = x.h.ctx.services["channels"]
        with x.h.ctx.session() as s:
            info = engine.supervisor.info(s.get(tm.TeamChannelInstallation, created["id"]))
        channel = fs.FeishuChannel(info, engine.handle)
        channel.bot_open_id = fake.bot_open_id
        channel.bot_union_id = fake.bot_union_id

        # 1. send_files 图片上传 4xx 时自动降级走 upload_file -> msg_type=file
        fake.image_upload_error = (400, 234001, "unsupported image format")
        channel.send_files(
            ce.OutboundMessage(chat_id="oc_p1", text="", sender_id="ou_alice"),
            [ce.FileRef("blob_1", "photo.webp", "image/webp", len(PNG))],
            lambda _bid: PNG,
        )
        assert fake.sent()[-1]["msg_type"] == "file" and "file_up_1" in fake.sent()[-1]["content"]
        fake.image_upload_error = None

        # 2. on_settled 在缓存为空时回落到 list_reactions 扫出并删掉 Typing 表情
        fake.reactions["om_sweep"] = [
            {
                "reaction_id": "r_old",
                "operator": {"operator_type": "app", "operator_id": "cli_lark"},
                "reaction_type": {"emoji_type": "Typing"},
            }
        ]
        channel.on_settled(ce.OutboundMessage(chat_id="oc_p1", text="ok", reply_to="om_sweep"), True)
        assert fake.reactions["om_sweep"] == []

        # 3. merge_forward 入站消息展开子消息为 <forwarded_messages>
        fake.parent_messages["om_fwd"] = [
            {
                "message_id": "om_fwd",
                "msg_type": "merge_forward",
                "sender": {"id": "ou_alice", "sender_type": "user"},
                "body": {"content": "{}"},
            },
            {
                "message_id": "om_child_1",
                "msg_type": "text",
                "sender": {"id": "ou_bob", "sender_type": "user"},
                "body": {"content": json.dumps({"text": "第一条转发消息"})},
            },
        ]
        dec_fwd = fs.decode_event(
            _event_payload(mid="om_fwd", chat_id="oc_p1", chat_type="p2p", msg_type="merge_forward", content="{}"),
            created["id"],
            channel.bot_open_id,
            channel.bot_union_id,
        )
        assert dec_fwd is not None
        fs.enrich_inbound(dec_fwd, "cli_lark", "sec_lark", api_base=fs.LARK_API_BASE)
        assert "<forwarded_messages>" in dec_fwd.msg.context and "[Bob]: 第一条转发消息" in dec_fwd.msg.context
        assert dec_fwd.msg.has_selected_context is True
    finally:
        fs.http_request = old_req


def test_send_files_multi_attachment_preserves_reply_to_and_fallback(fake: FakeFeishu) -> None:
    _, channel = _setup_feishu(fake)

    blobs = {
        "b_img": PNG,
        "b_pdf": b"%PDF-1.4",
    }
    files = [
        ce.FileRef("b_img", "pic.png", "image/png", len(PNG)),
        ce.FileRef("b_pdf", "doc.pdf", "application/pdf", len(b"%PDF-1.4")),
    ]
    channel.send_files(
        ce.OutboundMessage(chat_id="oc_p1", text="", reply_to="om_in_99", sender_id="ou_alice"),
        files,
        blobs.__getitem__,
    )
    last_two = fake.sent()[-2:]
    assert [m["path"] for m in last_two] == [
        "/open-apis/im/v1/messages/om_in_99/reply",
        "/open-apis/im/v1/messages/om_in_99/reply",
    ]
    assert [m["msg_type"] for m in last_two] == ["image", "file"]

    fake.reply_error_code = 230072
    channel.send_files(
        ce.OutboundMessage(chat_id="oc_p1", text="", reply_to="om_in_100", sender_id="ou_alice"),
        files,
        blobs.__getitem__,
    )
    fallback_two = fake.sent()[-2:]
    assert [m["path"] for m in fallback_two] == [
        "/open-apis/im/v1/messages?receive_id_type=chat_id",
        "/open-apis/im/v1/messages?receive_id_type=chat_id",
    ]
    reply_attempts = [
        call for call in fake.calls
        if call[0] == "POST" and call[1] == "/open-apis/im/v1/messages/om_in_100/reply"
    ]
    assert len(reply_attempts) == 1


def _bind_alice(x: Any, channel: fs.FeishuChannel, fake: FakeFeishu) -> None:
    ev_bind = _event_payload(
        mid="om_bind_u1",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "@_user_1 hi"},
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
    )
    dec = fs.decode_event(ev_bind, channel.info.id, channel.bot_open_id, channel.bot_union_id)
    assert dec is not None
    channel.run_inbound({"decoded": dec})
    tok = re.search(r"token=([\w-]+)", fake.sent()[-1]["content"]).group(1)
    assert x.h.client.post("/team/channel-bind", json={"token": tok, "username": "alice", "password": "pw-alice"}).status_code == 200


def test_feishu_group_thread_bare_at_followup_status_card_and_archive(fake: FakeFeishu) -> None:
    x, channel = _setup_feishu(fake)
    engine = x.h.ctx.services["channels"]
    _bind_alice(x, channel, fake)

    # 1. 群里纯 @ 机器人 -> 拉起话题并发送提示语，不创建 TeamRun，绑定已晋升的 thread_id
    ev_bare = _event_payload(
        mid="om_root_1",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "@_user_1"},
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
    )
    dec_bare = fs.decode_event(ev_bare, channel.info.id, channel.bot_open_id, channel.bot_union_id)
    assert dec_bare is not None and dec_bare.msg.addressed_to_bot
    channel.run_inbound({"decoded": dec_bare})

    prompt_msg = fake.sent()[-1]
    assert prompt_msg["path"] == "/open-apis/im/v1/messages/om_root_1/reply"
    assert prompt_msg["reply_in_thread"] is True
    assert "💡 小提示：直接说需求就好" in prompt_msg["content"]
    assert "<at " not in prompt_msg["content"]

    with x.h.ctx.session() as s:
        assert s.scalar(select(tm.TeamRun)) is None
        route = s.scalar(select(tm.TeamChannelChatBinding).where(tm.TeamChannelChatBinding.installation_id == x.feishu))
        assert route is not None and route.thread_id == "omt_for_om_root_1"
        thread_chat_id = route.chat_id

    # 2. 在该活跃话题内免 @ 追问 -> 进同一对话，先发运行中状态卡片，完成后 PATCH 成运行结束并回正文
    calls_before = len(fake.calls)
    ev_fu = _event_payload(
        mid="om_fu_1",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "你的全局系统提示词写在哪里"},
        mentions=[],
        thread_id="omt_for_om_root_1",
        root_id="om_root_1",
    )
    dec_fu = fs.decode_event(ev_fu, channel.info.id, channel.bot_open_id, channel.bot_union_id)
    assert dec_fu is not None and not dec_fu.msg.addressed_to_bot
    assert engine.is_active_thread(channel.info.id, "oc_g1", "omt_for_om_root_1", "om_root_1")
    channel.run_inbound({"decoded": dec_fu})

    running_card = fake.sent()[-1]
    assert running_card["path"] == "/open-apis/im/v1/messages/om_fu_1/reply"
    assert running_card["reply_in_thread"] is True
    assert running_card["msg_type"] == "interactive"
    assert "⏳ Claude Code · 运行中…" in running_card["content"]

    with x.h.ctx.session() as s:
        run = s.scalars(select(tm.TeamRun).order_by(tm.TeamRun.created_at.desc())).first()
        assert run is not None and run.chat_id == thread_chat_id

    finish(x, run.id, "我的系统提示词分几层生效。")
    reply_msg = fake.sent()[-1]
    assert reply_msg["path"] == "/open-apis/im/v1/messages/om_fu_1/reply"
    assert reply_msg["reply_in_thread"] is True
    assert "分几层生效" in reply_msg["content"]
    assert fake.patches, "status card should be patched when settled"
    patch_mid, patch_body = fake.patches[-1]
    assert patch_mid
    assert "✅ Claude Code · 运行结束" in patch_body["content"]

    # 3. 主群聊未 @ 及其他无关话题未 @ -> 全部静默丢弃（不调用富化接口，也不发送任何消息）
    calls_before_drop = len(fake.calls)
    for bad_mid, bad_tid in (("om_noise_main", ""), ("om_noise_other_thread", "omt_other")):
        ev_bad = _event_payload(mid=bad_mid, chat_id="oc_g1", chat_type="group", content={"text": "闲聊"}, thread_id=bad_tid)
        dec_bad = fs.decode_event(ev_bad, channel.info.id, channel.bot_open_id, channel.bot_union_id)
        assert dec_bad is not None
        channel.run_inbound({"decoded": dec_bad})
    assert len(fake.calls) == calls_before_drop and calls_before < calls_before_drop

    # 4. 在活跃话题里免 @ 发 /archive -> 提示已归档并归档对应对话；之后免 @ 不再响应
    ev_arch = _event_payload(
        mid="om_arch_1",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "/archive"},
        thread_id="omt_for_om_root_1",
        root_id="om_root_1",
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_arch, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    arch_notice = fake.sent()[-1]
    assert arch_notice["path"] == "/open-apis/im/v1/messages/om_arch_1/reply"
    assert arch_notice["reply_in_thread"] is True
    assert "🗄️ 话题已归档" in arch_notice["content"]
    assert not engine.is_active_thread(channel.info.id, "oc_g1", "omt_for_om_root_1", "om_root_1")

    with x.h.ctx.session() as s:
        assert s.get(tm.TeamChat, thread_chat_id).status == "archived"

    # 归档后免 @ 发消息 -> 静默忽略
    sent_count = len(fake.sent())
    ev_after_arch = _event_payload(
        mid="om_after_arch",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "已归档后不该回复"},
        thread_id="omt_for_om_root_1",
        root_id="om_root_1",
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_after_arch, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    assert len(fake.sent()) == sent_count

    # 5. 已归档话题里重新 @ 机器人 -> 重开新对话并正常运行
    ev_reopen = _event_payload(
        mid="om_reopen_1",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "@_user_1 重新开始"},
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
        thread_id="omt_for_om_root_1",
        root_id="om_root_1",
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_reopen, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    assert "⏳ Claude Code · 运行中…" in fake.sent()[-1]["content"]
    with x.h.ctx.session() as s:
        reopened_route = s.scalar(select(tm.TeamChannelChatBinding).where(
            tm.TeamChannelChatBinding.installation_id == x.feishu,
            tm.TeamChannelChatBinding.thread_id == "omt_for_om_root_1",
        ))
        assert reopened_route is not None and reopened_route.chat_id != thread_chat_id
        assert s.get(tm.TeamChat, reopened_route.chat_id).status == "active"


def test_feishu_group_top_level_at_opens_isolated_thread_and_idle_auto_archive(
    fake: FakeFeishu, monkeypatch: pytest.MonkeyPatch
) -> None:
    x, channel = _setup_feishu(fake)
    engine = x.h.ctx.services["channels"]
    _bind_alice(x, channel, fake)

    # 群主聊天里两次直接 @ 机器人提问 -> 自动各开独立话题和独立 TeamChat
    for mid, q in (("om_t1", "@_user_1 第一个问题"), ("om_t2", "@_user_1 第二个问题")):
        ev = _event_payload(
            mid=mid,
            chat_id="oc_g1",
            chat_type="group",
            content={"text": q},
            mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
        )
        channel.run_inbound({"decoded": fs.decode_event(ev, channel.info.id, channel.bot_open_id, channel.bot_union_id)})

    with x.h.ctx.session() as s:
        bindings = list(s.scalars(select(tm.TeamChannelChatBinding).where(
            tm.TeamChannelChatBinding.installation_id == x.feishu
        ).order_by(tm.TeamChannelChatBinding.created_at)))
        assert {b.thread_id for b in bindings} == {"omt_for_om_t1", "omt_for_om_t2"}
        assert len({b.chat_id for b in bindings}) == 2
        run_t1 = s.scalar(select(tm.TeamRun).where(tm.TeamRun.chat_id == bindings[0].chat_id))
        run_t2 = s.scalar(select(tm.TeamRun).where(tm.TeamRun.chat_id == bindings[1].chat_id))

    # 默认空闲归档阈值为 7 天
    monkeypatch.delenv("AWB_CHANNEL_THREAD_IDLE_SEC", raising=False)
    assert ce.THREAD_IDLE_ARCHIVE_SEC == 7 * 24 * 60 * 60
    assert ce._thread_idle_archive_sec() == float(7 * 24 * 60 * 60)

    # 运行中即使设很短阈值也不归档
    monkeypatch.setenv("AWB_CHANNEL_THREAD_IDLE_SEC", "1")
    with x.h.ctx.session() as s:
        b1 = s.get(tm.TeamChannelChatBinding, bindings[0].id)
        b1.updated_at = "2020-01-01T00:00:00.000Z"
    delay_running = engine.archive_idle_threads()
    assert delay_running is not None
    with x.h.ctx.session() as s:
        assert s.get(tm.TeamChat, bindings[0].chat_id).status == "active"

    # 完成两条话题运行并回传结果，再模拟超过空闲阈值 -> 自动归档并在话题里发提示
    polled = x.h.client.post("/team/node/v1/poll", json={"resources": None, "runs": []}, headers=x.h.default_node["headers"])
    assert polled.status_code == 200
    dispatches = {
        c["run"]["run_id"]: c["run"]
        for c in polled.json()["result"]["commands"]
        if c.get("type") == "run"
    }
    finish(x, run_t1.id, "第一个回复", dispatch=dispatches.get(run_t1.id))
    finish(x, run_t2.id, "第二个回复", dispatch=dispatches.get(run_t2.id))
    assert "✅ Claude Code · 运行结束" in fake.patches[-1][1]["content"]

    with x.h.ctx.session() as s:
        b1 = s.get(tm.TeamChannelChatBinding, bindings[0].id)
        b1.updated_at = "2020-01-01T00:00:00.000Z"
    engine.archive_idle_threads()

    with x.h.ctx.session() as s:
        assert s.get(tm.TeamChat, bindings[0].chat_id).status == "archived"
        assert s.get(tm.TeamChat, bindings[1].chat_id).status == "active"
    idle_notice = fake.sent()[-1]
    assert idle_notice["path"] == "/open-apis/im/v1/messages/om_t1/reply"
    assert idle_notice["reply_in_thread"] is True
    assert "🗄️ 话题已归档" in idle_notice["content"]


def test_feishu_non_chat_group_commands_do_not_open_dead_threads_and_thread_issue_delivers_in_thread(
    fake: FakeFeishu,
) -> None:
    x, channel = _setup_feishu(fake)
    _bind_alice(x, channel, fake)

    # 1. 主群聊里的 /help、/issue、空 /archive 不应以 reply_in_thread=True 拉起未绑定的空话题
    for mid, text in (
        ("om_help_main", "@_user_1 /help"),
        ("om_issue_main", "@_user_1 /issue 主群建任务"),
        ("om_arch_empty", "@_user_1 /archive"),
    ):
        ev = _event_payload(
            mid=mid,
            chat_id="oc_g1",
            chat_type="group",
            content={"text": text},
            mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
        )
        channel.run_inbound({"decoded": fs.decode_event(ev, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
        reply = fake.sent()[-1]
        assert reply["path"] == f"/open-apis/im/v1/messages/{mid}/reply"
        assert reply["reply_in_thread"] is False

    # 2. 活跃话题内的 /help 和 /issue 仍留在原话题内，且 /issue 完成结果回传到该话题
    ev_start = _event_payload(
        mid="om_th_root",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "@_user_1"},
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_start, channel.info.id, channel.bot_open_id, channel.bot_union_id)})

    ev_th_help = _event_payload(
        mid="om_th_help",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "/help"},
        thread_id="omt_for_om_th_root",
        root_id="om_th_root",
        parent_id="om_th_root",
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_th_help, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    help_reply = fake.sent()[-1]
    assert help_reply["path"] == "/open-apis/im/v1/messages/om_th_help/reply"
    assert help_reply["reply_in_thread"] is True

    ev_th_issue = _event_payload(
        mid="om_th_issue",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "/issue 话题内建任务"},
        thread_id="omt_for_om_th_root",
        root_id="om_th_root",
        parent_id="om_th_root",
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_th_issue, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    issue_ack = fake.sent()[-1]
    assert issue_ack["path"] == "/open-apis/im/v1/messages/om_th_issue/reply"
    assert issue_ack["reply_in_thread"] is True

    from awb_cp.team.core import iso

    with x.h.ctx.session() as s:
        issue = s.scalars(select(tm.TeamIssue).where(tm.TeamIssue.title == "话题内建任务")).first()
        assert issue is not None
        run = s.scalars(select(tm.TeamRun).where(tm.TeamRun.issue_id == issue.id)).first()
        assert run is not None
        run_id = run.id
        s.add(
            tm.TeamComment(
                id="tcmt_th_issue_1",
                issue_id=issue.id,
                space_id=issue.space_id,
                author_type="employee",
                author_id=x.emp,
                content="已完成修复",
                type="comment",
                thread_root_id="tcmt_th_issue_1",
                source_run_id=run_id,
                created_at=iso(),
                updated_at=iso(),
            )
        )
    polled = x.h.client.post("/team/node/v1/poll", json={"resources": None, "runs": []}, headers=x.h.default_node["headers"])
    assert polled.status_code == 200
    dispatch = next(
        c["run"]
        for c in polled.json()["result"]["commands"]
        if c.get("type") == "run" and c["run"]["run_id"] == run_id
    )
    x.h.start_dispatch(dispatch, {"work_dir": "/w"})
    done = x.h.client.post(
        f"/team/node/v1/runs/{run_id}/complete",
        headers=x.h.default_node["headers"],
        json={"output": "done", "session_id": "s1", "work_dir": "/w"},
    )
    assert done.status_code == 200, done.text
    issue_res = fake.sent()[-1]
    assert issue_res["path"] == "/open-apis/im/v1/messages/om_th_issue/reply"
    assert issue_res["reply_in_thread"] is True
    assert "已完成修复" in issue_res["content"]


def test_feishu_deliver_promotes_thread_binding_when_status_card_fails(
    fake: FakeFeishu, monkeypatch: pytest.MonkeyPatch
) -> None:
    x, channel = _setup_feishu(fake)
    engine = x.h.ctx.services["channels"]
    _bind_alice(x, channel, fake)

    # 模拟 on_ingested 发状态卡时失败，未能提前回写 opened_thread_id
    def fail_on_ingested(_out: ce.OutboundMessage) -> None:
        raise RuntimeError("transient card error")

    monkeypatch.setattr(fs.FeishuChannel, "on_ingested", lambda self, out: fail_on_ingested(out))

    ev_q = _event_payload(
        mid="om_card_fail",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "@_user_1 帮我查日志"},
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_q, channel.info.id, channel.bot_open_id, channel.bot_union_id)})

    with x.h.ctx.session() as s:
        route = s.scalar(select(tm.TeamChannelChatBinding).where(tm.TeamChannelChatBinding.installation_id == x.feishu))
        assert route is not None and route.thread_id == "root:om_card_fail"
        run = s.scalar(select(tm.TeamRun).where(tm.TeamRun.chat_id == route.chat_id))
        assert run is not None

    # 最终回复由 _deliver 发出并拉起话题，应把 route 和 delivery 的 thread_id 一并晋升为 omt_for_om_card_fail
    finish(x, run.id, "查到了，已定位。")
    with x.h.ctx.session() as s:
        route = s.scalar(select(tm.TeamChannelChatBinding).where(tm.TeamChannelChatBinding.installation_id == x.feishu))
        delivery = s.get(tm.TeamChannelRunDelivery, run.id)
        assert route is not None and route.thread_id == "omt_for_om_card_fail"
        assert delivery is not None and delivery.thread_id == "omt_for_om_card_fail"

    assert engine.is_active_thread(channel.info.id, "oc_g1", "omt_for_om_card_fail")


def test_feishu_main_group_quote_reply_isolation_and_active_thread_root_quote_skip(fake: FakeFeishu) -> None:
    x, channel = _setup_feishu(fake)
    engine = x.h.ctx.services["channels"]
    _bind_alice(x, channel, fake)

    fake.parent_messages["om_plain_0"] = [
        {
            "message_id": "om_plain_0",
            "msg_type": "text",
            "sender": {"id": "ou_bob", "sender_type": "user"},
            "body": {"content": json.dumps({"text": "线上接口超时了"})},
        }
    ]
    fake.parent_messages["om_quote_1"] = [
        {
            "message_id": "om_quote_1",
            "msg_type": "text",
            "sender": {"id": "ou_alice", "sender_type": "user"},
            "body": {"content": json.dumps({"text": "第一个引用问题"})},
        }
    ]
    fake.parent_messages["om_mid_reply"] = [
        {
            "message_id": "om_mid_reply",
            "msg_type": "text",
            "sender": {"id": "ou_bob", "sender_type": "user"},
            "body": {"content": json.dumps({"text": "补充报错堆栈"})},
        }
    ]

    # 1. 主群里两次引用同一条普通消息 om_plain_0 并 @ 机器人（thread_id=""，root_id="om_plain_0"）-> 各开独立话题不串线
    for mid, text in (("om_quote_1", "@_user_1 第一个引用问题"), ("om_quote_2", "@_user_1 第二个引用问题")):
        ev = _event_payload(
            mid=mid,
            chat_id="oc_g1",
            chat_type="group",
            content={"text": text},
            mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
            parent_id="om_plain_0",
            root_id="om_plain_0",
            thread_id="",
        )
        channel.run_inbound({"decoded": fs.decode_event(ev, channel.info.id, channel.bot_open_id, channel.bot_union_id)})

    with x.h.ctx.session() as s:
        bindings = list(s.scalars(select(tm.TeamChannelChatBinding).where(
            tm.TeamChannelChatBinding.installation_id == x.feishu
        ).order_by(tm.TeamChannelChatBinding.created_at)))
        assert {b.thread_id for b in bindings} == {"omt_for_om_quote_1", "omt_for_om_quote_2"}
        assert len({b.chat_id for b in bindings}) == 2
        first_user_msg = s.scalars(select(tm.TeamChatMessage).where(
            tm.TeamChatMessage.chat_id == bindings[0].chat_id,
            tm.TeamChatMessage.role == "user",
        )).first()
        assert first_user_msg is not None and "线上接口超时了" in first_user_msg.content

    # 2. 主群里未 @ 引用 om_quote_1（thread_id=""，root_id="om_quote_1"）-> 不算活跃话题，应静默丢弃
    assert not engine.is_active_thread(channel.info.id, "oc_g1", "", "om_quote_1")
    sent_before_noise = len(fake.sent())
    ev_main_quote_noise = _event_payload(
        mid="om_quote_noise",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "只是引用闲聊"},
        parent_id="om_quote_1",
        root_id="om_quote_1",
        thread_id="",
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_main_quote_noise, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    assert len(fake.sent()) == sent_before_noise

    # 3. 活跃话题内普通追问（飞书默认 parent_id == root_id）不重复拉取根消息，且裸发 /clear 干净生效不重跑根消息
    get_msg_calls_before = sum(1 for m, p, _ in fake.calls if m == "GET" and p.startswith("/open-apis/im/v1/messages/"))
    ev_clear = _event_payload(
        mid="om_th_clear",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "/clear"},
        parent_id="om_quote_1",
        root_id="om_quote_1",
        thread_id="omt_for_om_quote_1",
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_clear, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    get_msg_calls_after = sum(1 for m, p, _ in fake.calls if m == "GET" and p.startswith("/open-apis/im/v1/messages/"))
    assert get_msg_calls_after == get_msg_calls_before
    assert "✅ 已清空上下文" in fake.sent()[-1]["content"]

    # 4. 活跃话题内显式引用另一条消息（parent_id != root_id）仍正常拉取引用内容
    ev_explicit_quote = _event_payload(
        mid="om_th_exp_quote",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "看这条堆栈"},
        parent_id="om_mid_reply",
        root_id="om_quote_1",
        thread_id="omt_for_om_quote_1",
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_explicit_quote, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    with x.h.ctx.session() as s:
        latest_msg = s.scalars(select(tm.TeamChatMessage).where(
            tm.TeamChatMessage.role == "user"
        ).order_by(tm.TeamChatMessage.created_at.desc(), tm.TeamChatMessage.id.desc())).first()
        assert latest_msg is not None and "补充报错堆栈" in latest_msg.content and "看这条堆栈" in latest_msg.content


def test_feishu_topic_group_treated_as_group_with_thread_auto_reply(fake: FakeFeishu) -> None:
    x, channel = _setup_feishu(fake)
    _bind_alice(x, channel, fake)

    # 1. 话题群里未 @ 且未绑定的话题 -> 静默忽略，不会当成 p2p 乱插话
    sent_before = len(fake.sent())
    ev_noise = _event_payload(
        mid="om_tg_noise",
        chat_id="oc_tg1",
        chat_type="topic_group",
        content={"text": "大家看下这个方案"},
        thread_id="omt_tg_1",
    )
    dec_noise = fs.decode_event(ev_noise, channel.info.id, channel.bot_open_id, channel.bot_union_id)
    assert dec_noise is not None and dec_noise.msg.chat_type == ce.GROUP and not dec_noise.msg.addressed_to_bot
    channel.run_inbound({"decoded": dec_noise})
    assert len(fake.sent()) == sent_before

    # 2. 话题群里 @ 机器人激活后，同一话题内后续追问免 @ 自动回复
    ev_at = _event_payload(
        mid="om_tg_at",
        chat_id="oc_tg1",
        chat_type="topic_group",
        content={"text": "@_user_1 帮我跟进"},
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
        thread_id="omt_tg_2",
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_at, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    assert "⏳ Claude Code · 运行中…" in fake.sent()[-1]["content"]

    ev_fu = _event_payload(
        mid="om_tg_fu",
        chat_id="oc_tg1",
        chat_type="topic_group",
        content={"text": "再补一条细节"},
        thread_id="omt_tg_2",
        root_id="om_tg_at",
        parent_id="om_tg_at",
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_fu, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    assert fake.sent()[-1]["path"] == "/open-apis/im/v1/messages/om_tg_fu/reply"
    assert fake.sent()[-1]["reply_in_thread"] is True


def _group_item(
    mid: str,
    sender_id: str,
    text: str,
    *,
    create_time: str,
    msg_type: str = "text",
    deleted: bool = False,
    sender_type: str = "user",
    content: dict[str, Any] | None = None,
) -> dict[str, Any]:
    raw = content if content is not None else ({"image_key": text} if msg_type == "image" else {"text": text})
    return {
        "message_id": mid,
        "msg_type": msg_type,
        "create_time": create_time,
        "deleted": deleted,
        "sender": {"id": sender_id, "sender_type": sender_type},
        "body": {"content": json.dumps(raw)},
    }


def _list_message_calls(fake: FakeFeishu) -> list[str]:
    return [
        p
        for m, p, _ in fake.calls
        if m == "GET" and (p == "/open-apis/im/v1/messages" or p.startswith("/open-apis/im/v1/messages?"))
    ]


def test_feishu_group_first_at_attaches_recent_context_and_aligns_images(fake: FakeFeishu) -> None:
    x, channel = _setup_feishu(fake)
    _bind_alice(x, channel, fake)

    # 构造超过 10 条的群聊历史：含 deleted/system/未来消息，及 6 张图片（1..6）
    items: list[dict[str, Any]] = [
        _group_item("om_old_0", "ou_bob", "太早的消息不该带入", create_time="1700000000000"),
        _group_item("om_img_1", "ou_bob", "img_r1", msg_type="image", create_time="1700000001000"),
        _group_item("om_del", "ou_bob", "已撤回", deleted=True, create_time="1700000002000"),
        _group_item("om_sys", "ou_bob", "进群通知", msg_type="system", create_time="1700000003000"),
    ]
    for i in range(2, 7):
        items.append(_group_item(f"om_img_{i}", "ou_bob", f"img_r{i}", msg_type="image", create_time=str(1700000003000 + i * 1000)))
    for i in range(1, 5):
        items.append(_group_item(f"om_txt_{i}", "ou_bob", f"第{i}条排查线索", create_time=str(1700000010000 + i * 1000)))
    items.append(_group_item("om_future", "ou_bob", "触发之后才发的消息", create_time="1700000099000"))
    fake.chat_messages["oc_g1"] = items

    # 用户本人带 1 张图，同时引用的消息带 1 张图：总上限 8，因此 recent 最多保留 5 张最新图
    fake.parent_messages["om_q_img"] = [
        _group_item("om_q_img", "ou_bob", "img_quote", msg_type="image", create_time="1700000009000"),
    ]
    ev = _event_payload(
        mid="om_cur_at",
        chat_id="oc_g1",
        chat_type="group",
        msg_type="post",
        content={
            "zh_cn": {
                "content": [
                    [{"tag": "at", "user_id": "ou_bot_1", "user_name": "小飞"}, {"tag": "text", "text": " 帮我修改这个问题"}],
                    [{"tag": "img", "image_key": "img_cur_user"}],
                ]
            }
        },
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
        parent_id="om_q_img",
        root_id="om_q_img",
    )
    decoded = fs.decode_event(ev, channel.info.id, channel.bot_open_id, channel.bot_union_id)
    assert decoded is not None
    decoded.msg.extra["create_time"] = "1700000020000"
    channel.run_inbound({"decoded": decoded})

    with x.h.ctx.session() as s:
        latest_msg = s.scalars(select(tm.TeamChatMessage).where(
            tm.TeamChatMessage.role == "user"
        ).order_by(tm.TeamChatMessage.created_at.desc(), tm.TeamChatMessage.id.desc())).first()
        assert latest_msg is not None
        content = latest_msg.content
        assert '<recent_context count="10">' in content
        assert "太早的消息不该带入" not in content
        assert "已撤回" not in content
        assert "进群通知" not in content
        assert "触发之后才发的消息" not in content
        # 顺序旧->新，最新 5 张图（img_2..img_6）被替换成 [Image: <att_id>]，第 1 张保留原始 [Image]
        assert content.index("第1条排查线索") < content.index("第4条排查线索")
        assert content.index("<recent_context") < content.index("> **Bob:**") < content.index("帮我修改这个问题")
        assert "[引用图片]" in content
        assert content.count("[Image:") == 5
        assert "\n[Bob]: [Image]\n" in content
        atts = list(s.scalars(select(tm.TeamAttachment).where(tm.TeamAttachment.chat_message_id == latest_msg.id)))
        assert len(atts) == 7  # 5 recent + 1 quote + 1 user


def test_feishu_group_skips_recent_on_commands_bare_at_and_active_thread(fake: FakeFeishu) -> None:
    x, channel = _setup_feishu(fake)
    _bind_alice(x, channel, fake)

    fake.chat_messages["oc_g1"] = [
        _group_item("om_hist_1", "ou_bob", "历史闲聊", create_time="1700000001000"),
    ]
    calls_before = len(_list_message_calls(fake))

    # 1. 纯 @、/new、/clear、/help、/archive、/issue 都不拉群历史
    for idx, text in enumerate(("@_user_1", "@_user_1 /new", "@_user_1 /clear", "@_user_1 /help", "@_user_1 /archive", "@_user_1 /issue 修bug")):
        ev = _event_payload(
            mid=f"om_skip_{idx}",
            chat_id="oc_g1",
            chat_type="group",
            content={"text": text},
            mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
        )
        decoded = fs.decode_event(ev, channel.info.id, channel.bot_open_id, channel.bot_union_id)
        assert decoded is not None
        channel.run_inbound({"decoded": decoded})
    assert len(_list_message_calls(fake)) == calls_before

    # 2. 首次带正文 @ 开话题拉一次群历史，后续在同一活跃话题内追问不再拉主群历史
    ev_open = _event_payload(
        mid="om_open_thread",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "@_user_1 看下上面问题"},
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_open, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    assert len(_list_message_calls(fake)) == calls_before + 1

    ev_followup = _event_payload(
        mid="om_fu_1",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "补充一条日志"},
        thread_id="omt_for_om_open_thread",
        root_id="om_open_thread",
        parent_id="om_open_thread",
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_followup, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    assert len(_list_message_calls(fake)) == calls_before + 1


def test_feishu_group_quote_dedup_and_recent_fetch_failure_graceful(fake: FakeFeishu) -> None:
    x, channel = _setup_feishu(fake)
    _bind_alice(x, channel, fake)

    fake.parent_messages["om_q_target"] = [
        _group_item("om_q_target", "ou_bob", "接口 502 报错", create_time="1700000002000"),
    ]
    fake.chat_messages["oc_g1"] = [
        _group_item("om_prev_1", "ou_bob", "刚发了版", create_time="1700000001000"),
        _group_item("om_q_target", "ou_bob", "接口 502 报错", create_time="1700000002000"),
    ]
    ev_quote = _event_payload(
        mid="om_at_quote",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "@_user_1 查一下这条"},
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
        parent_id="om_q_target",
        root_id="om_q_target",
        create_time="1700000010000",
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_quote, channel.info.id, channel.bot_open_id, channel.bot_union_id)})

    with x.h.ctx.session() as s:
        user_msg = s.scalars(select(tm.TeamChatMessage).where(
            tm.TeamChatMessage.role == "user"
        ).order_by(tm.TeamChatMessage.created_at.desc(), tm.TeamChatMessage.id.desc())).first()
        assert user_msg is not None
        assert "刚发了版" in user_msg.content
        assert user_msg.content.count("接口 502 报错") == 1

    # 群历史拉取失败时消息依然正常投递
    fake.list_messages_error = (400, 230027, "no permission")
    ev_err = _event_payload(
        mid="om_at_err",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "@_user_1 继续执行"},
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_err, channel.info.id, channel.bot_open_id, channel.bot_union_id)})
    assert "⏳ Claude Code · 运行中…" in fake.sent()[-1]["content"]


def test_feishu_live_group_history_tool_pagination_clear_and_prompt(fake: FakeFeishu) -> None:
    x, channel = _setup_feishu(fake)
    _bind_alice(x, channel, fake)

    fake.chat_messages["oc_g1"] = [
        _group_item("om_1", "ou_bob", "第一条群消息", create_time="1700000001000"),
        _group_item("om_2", "ou_alice", "第二条群消息", create_time="1700000002000"),
        _group_item("om_3", "ou_bot_1", "机器人回复", sender_type="app", create_time="1700000003000"),
        _group_item("om_4", "ou_bob", "第四条群消息", create_time="1700000004000"),
    ]
    fake.parent_messages["om_3"] = [
        _group_item("om_3", "ou_bot_1", "机器人回复", sender_type="app", create_time="1700000003000"),
    ]

    ev_open = _event_payload(
        mid="om_hist_open",
        chat_id="oc_g1",
        chat_type="group",
        content={"text": "@_user_1 看下历史"},
        mentions=[{"key": "@_user_1", "id": {"open_id": "ou_bot_1", "union_id": "on_bot_1"}, "name": "小飞"}],
    )
    channel.run_inbound({"decoded": fs.decode_event(ev_open, channel.info.id, channel.bot_open_id, channel.bot_union_id)})

    with x.h.ctx.session() as s:
        binding = s.scalar(select(tm.TeamChannelChatBinding).where(
            tm.TeamChannelChatBinding.installation_id == x.feishu,
            tm.TeamChannelChatBinding.thread_id == "omt_for_om_hist_open",
        ))
        assert binding is not None
        chat = s.get(tm.TeamChat, binding.chat_id)
        assert chat is not None
        run = s.scalar(select(tm.TeamRun).where(tm.TeamRun.chat_id == chat.id))
        assert run is not None
        built = x.h.ctx.services["prompts"].build(s, run)
        assert "This is a Feishu group." in built["prompt"]
        assert "including ones that did not @ you" in built["prompt"]

        from awb_cp.team.chat import _live_group_history

        page1 = _live_group_history(s, chat, {"limit": 2})
        assert page1 is not None
        assert [m["text"] for m in page1["messages"]] == ["机器人回复", "第四条群消息"]
        assert page1["has_more"] is True and page1["next_cursor"]

        page2 = _live_group_history(s, chat, {"before": page1["next_cursor"], "limit": 2})
        assert page2 is not None
        assert [m["text"] for m in page2["messages"]] == ["第一条群消息", "第二条群消息"]
        assert page2["has_more"] is False and page2["next_cursor"] == ""

        # 模拟 /clear 设定 context_start_message_id="om_3"，只返回 om_3 及之后的消息
        binding.context_start_message_id = "om_3"
        s.flush()
        after_clear = _live_group_history(s, chat, {"limit": 10})
        assert after_clear is not None
        assert [m["id"] for m in after_clear["messages"]] == ["om_3", "om_4"]
        assert after_clear["has_more"] is False and after_clear["next_cursor"] == ""
