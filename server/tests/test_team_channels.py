"""聊天工具渠道引擎（ADR-0043）：连接管理、账号绑定、入站流水线、结果发回。经 lab 测试渠道驱动。"""

from __future__ import annotations

import base64
import functools
import json
import logging
import re
from types import SimpleNamespace

import pytest
from sqlalchemy import select

from awb_cp.team import channel_dingtalk
from awb_cp.team import channel_engine as ce
from awb_cp.team import channels
from awb_cp.team import models as tm
from awb_cp.team.core import TeamConflict, TeamError, TeamForbidden, iso, iso_after
import team_harness
from team_harness import TeamHarness

SECRET = "test-secret-1"
BRIDGE_TOKEN = "bridge-token-0123456789"
BOTH = {"dingtalk": True, "weaver": True, "weaver_bridge_token": BRIDGE_TOKEN}


def _fake_dingtalk(url: str, body: dict, headers: dict) -> tuple[int, dict]:
    """单测里不出网：换令牌一律成功（连接时校验凭证用），别的开放平台接口答 503。"""
    if url.endswith("/v1.0/oauth2/accessToken"):
        return 200, {"accessToken": "t-" + body["appKey"], "expireIn": 7200}
    return 503, {}


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(team_harness, "Settings", functools.partial(team_harness.Settings,
                                                                     public_base_url="http://cp.test/"))
    monkeypatch.setenv("AWB_CHANNEL_TEST", "1")
    channels.TEST_OUTBOX.clear()
    # 单测里钉钉连接线程不出网：开放平台一律答 503
    monkeypatch.setattr(channel_dingtalk, "http_json", _fake_dingtalk)


def setup(access: str = "space") -> SimpleNamespace:
    h = TeamHarness()
    h.service.set_channel_settings(BOTH)
    h.ctx.services["channels"].spawn = lambda fn: fn()
    alice, bob, carol, zed = (h.add_user(n) for n in ("alice", "bob", "carol", "zed"))
    emp = h.store.create_user(username="emp-a", password="x", kind="ai")
    h.store.assign_user(emp["id"], h.default_node["id"])
    with h.ctx.session() as s:
        s.add(tm.TeamSpace(id="tsp", name="S", slug="s", issue_prefix="S", settings_json={}, created_by=alice["id"],
                           created_at=iso(), updated_at=iso()))
        for u, role in ((alice, "owner"), (bob, "member"), (carol, "admin")):
            s.add(tm.TeamMember(space_id="tsp", user_id=u["id"], role=role, created_at=iso()))
        s.add(tm.TeamEmployee(user_id=emp["id"], space_id="tsp", owner_id=alice["id"], name="Eve", engine="claude",
                              model="m", access=access, starters_json=[], access_members_json=[], custom_env_json={},
                              mcp_config_json={}, created_at=iso(), updated_at=iso()))
    x = SimpleNamespace(h=h, alice=alice, bob=bob, carol=carol, zed=zed, emp=emp["id"])
    x.inst = api(x, "POST", f"/v1/employees/{x.emp}/channels", alice,
                 {"channel_type": "test", "config": {"secret": SECRET}})["id"]
    return x


def api(x, method, path, user, body=None, status=200):
    r = x.h.client.request(method, f"/team{path}", json=body, headers=user["headers"])
    assert r.status_code == status, r.text
    return r.json().get("result") if status == 200 else r.json()


def inbound(x, text, *, sender="u-alice", chat="c-1", chat_type="p2p", mid=None, addressed=False, media=None,
            status=200):
    inbound.n = getattr(inbound, "n", 0) + 1
    r = x.h.client.post(f"/team/hooks/channel-test/{x.inst}/inbound", headers={"X-Channel-Test-Secret": SECRET}, json={
        "message_id": mid or f"m-{inbound.n}", "chat_id": chat, "chat_type": chat_type, "sender_id": sender,
        "text": text, "addressed_to_bot": addressed, "media": media or []})
    assert r.status_code == status, r.text
    return r.json().get("result")


def outbox(x):
    r = x.h.client.get(f"/team/hooks/channel-test/{x.inst}/outbox", headers={"X-Channel-Test-Secret": SECRET})
    assert r.status_code == 200, r.text
    return r.json()["result"]


def bind(x, sender, user):
    res = inbound(x, "hello", sender=sender)
    assert res["outcome"] == "needs_binding"
    token = re.search(r"token=([\w-]+)", outbox(x)[-1]["text"]).group(1)
    r = x.h.client.post("/team/channel-bind", json={"token": token, "username": user["username"],
                                                   "password": "pw-" + user["username"]})
    assert r.status_code == 200, r.text
    return r.json()["result"]


def finish(x, run_id, output="done", status="complete", dispatch=None):
    r = x.h.client.post("/team/node/v1/poll", json={"resources": None, "runs": []}, headers=x.h.default_node["headers"])
    dispatch = dispatch or next(c["run"] for c in r.json()["result"]["commands"] if c.get("type") == "run" and c["run"]["run_id"] == run_id)
    x.h.start_dispatch(dispatch, {"generation": dispatch["generation"], "work_dir": "/w"})
    r = x.h.client.post(f"/team/node/v1/runs/{run_id}/{status}", headers=x.h.default_node["headers"],
                        json={"generation": dispatch["generation"], "output": output, "error": output,
                              "session_id": "s1", "work_dir": "/w"})
    assert r.status_code == 200, r.text
    return dispatch


# ---------------------------------------------------------------------------
# 开关与连接管理
# ---------------------------------------------------------------------------


def test_platforms_off_until_admin_enables_them() -> None:
    x = setup()
    x.h.service.set_channel_settings({"dingtalk": False, "weaver": False})
    assert api(x, "GET", "/v1/channels/config", x.bob) == {"enabled": False, "types": []}
    ding = {"channel_type": "dingtalk", "config": {"app_key": "ak-1", "app_secret": "sk-1"}}
    r = api(x, "POST", f"/v1/employees/{x.emp}/channels", x.alice, ding, status=400)
    assert r["code"] == "team_channel_type_disabled"
    # 只开钉钉：界面只列钉钉
    view = x.h.service.set_channel_settings({"dingtalk": True})
    assert {k: view[k] for k in ("dingtalk", "weaver", "public_base_url_configured")} == {
        "dingtalk": True, "weaver": False, "public_base_url_configured": True}
    assert [t["type"] for t in api(x, "GET", "/v1/channels/config", x.bob)["types"]] == ["dingtalk"]
    view = api(x, "POST", f"/v1/employees/{x.emp}/channels", x.alice, ding)
    # 关掉后：连接不列出、消息不处理；重新打开照旧
    x.h.service.set_channel_settings({"dingtalk": False})
    assert [c["channel_type"] for c in api(x, "GET", "/v1/spaces/tsp/channels", x.alice)] == ["test"]
    with x.h.ctx.session() as s:
        assert s.get(tm.TeamChannelInstallation, view["id"]).status == "active"
    x.h.service.set_channel_settings({"dingtalk": True})
    assert view["id"] in [c["id"] for c in api(x, "GET", "/v1/spaces/tsp/channels", x.alice)]


def test_platform_switch_drops_messages_while_off() -> None:
    x = setup()
    bind(x, "u-alice", x.alice)
    with x.h.ctx.session() as s:
        s.get(tm.TeamChannelInstallation, x.inst).channel_type = "dingtalk"  # 借测试连接验关掉的平台
    x.h.service.set_channel_settings({"dingtalk": False})
    assert x.h.ctx.services["channels"].handle(ce.InboundMessage(
        installation_id=x.inst, message_id="m-off", chat_id="c-1", chat_type="p2p", sender_id="u-alice",
        text="hi")).drop_reason == "platform_disabled"


def test_admin_switch_needs_public_url_and_bools(monkeypatch: pytest.MonkeyPatch) -> None:
    from awb_cp.service import ControlPlaneError

    monkeypatch.setattr(team_harness, "Settings", functools.partial(team_harness.Settings, public_base_url=None))
    h = TeamHarness()
    with pytest.raises(ControlPlaneError, match="public base URL"):
        h.service.set_channel_settings({"weaver": True})
    assert h.service.channel_settings_view() == {
        "dingtalk": False, "weaver": False, "feishu": False, "public_base_url_configured": False,
        "weaver_bridge_token_configured": False, "weaver_bridge_token_fingerprint": None}
    h.service.apply_platform_settings({"public_base_url": "http://cp.example/"})
    with pytest.raises(ControlPlaneError, match="true or false"):
        h.service.set_channel_settings({"weaver": "yes"})
    # 泛微要先有桥接令牌；令牌太短不收；只回是否配置和指纹，不回原文
    with pytest.raises(ControlPlaneError, match="bridge token"):
        h.service.set_channel_settings({"weaver": True})
    with pytest.raises(ControlPlaneError, match="at least 16"):
        h.service.set_channel_settings({"weaver": True, "weaver_bridge_token": "short"})
    view = h.service.set_channel_settings({"weaver": True, "weaver_bridge_token": BRIDGE_TOKEN})
    assert view["weaver"] is True and view["weaver_bridge_token_configured"] is True
    assert BRIDGE_TOKEN not in str(view) and h.service.weaver_bridge_token() == BRIDGE_TOKEN
    assert h.service.set_channel_settings({"weaver": False, "dingtalk": True})["weaver_bridge_token_configured"]
    # 空串清除令牌；泛微开着时不能清
    with pytest.raises(ControlPlaneError, match="bridge token"):
        h.service.set_channel_settings({"weaver": True, "weaver_bridge_token": ""})
    assert h.service.set_channel_settings({"weaver_bridge_token": ""})["weaver_bridge_token_configured"] is False


def test_startup_retires_encrypted_secrets_column() -> None:
    """1.7.0 开发期的库：凭证列叫 secrets_enc（加密）。启动时删掉它，那些连接改成已断开，要人重新连。"""
    from sqlalchemy import create_engine, inspect, text
    from awb_cp.control_store import ControlStore

    engine = create_engine("sqlite://", future=True)
    ControlStore(engine=engine)
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE team_channel_installations DROP COLUMN secrets_json"))
        conn.execute(text("ALTER TABLE team_channel_installations DROP COLUMN bot_identity_issue"))
        conn.execute(text("ALTER TABLE team_channel_installations ADD COLUMN secrets_enc TEXT NOT NULL DEFAULT ''"))
        conn.execute(text("INSERT INTO team_channel_installations (id, space_id, employee_id, channel_type, app_id, "
                          "config_json, secrets_enc, bot_name, installer_id, status, created_at, updated_at) VALUES "
                          "('i1', 's', 'e', 'dingtalk', 'ak', '{}', 'gAAAA', '', 'u', 'active', 't', 't')"))
    ControlStore(engine=engine)
    assert "secrets_enc" not in {c["name"] for c in inspect(engine).get_columns("team_channel_installations")}
    with engine.connect() as conn:
        assert conn.execute(text("SELECT status, secrets_json FROM team_channel_installations")).one() == ("revoked", "{}")
    ControlStore(engine=engine)  # 可重入


def test_config_lists_ui_platforms_without_test() -> None:
    x = setup()
    cfg = api(x, "GET", "/v1/channels/config", x.bob)
    assert cfg["enabled"] is True and [t["type"] for t in cfg["types"]] == ["dingtalk", "weaver"]
    assert [t["callback_url"] for t in cfg["types"]] == ["", "http://cp.test/team/hooks/weaver/callback"]
    weaver = cfg["types"][1]["fields"]
    assert {"key": "callback_secret", "secret": True, "min_len": 8} in weaver


def test_connect_validates_fields_permissions_and_uniqueness() -> None:
    x = setup()
    path = f"/v1/employees/{x.emp}/channels"
    ding = {"channel_type": "dingtalk", "config": {"app_key": "ak-1", "app_secret": "sk-1"}}
    # 普通成员不是所有者，不能连；管理员可以
    assert api(x, "POST", path, x.bob, ding, status=403)["code"] == "team_channel_manage_forbidden"
    api(x, "POST", path, x.alice, {"channel_type": "dingtalk", "config": {"app_key": "ak-1"}}, status=400)
    api(x, "POST", path, x.alice, {"channel_type": "weaver", "config": {"robot_token": "t", "callback_secret": "short"}},
        status=400)
    api(x, "POST", path, x.alice, {"channel_type": "slack", "config": {}}, status=400)
    view = api(x, "POST", path, x.carol, ding)
    assert view["config"] == {"app_key": "ak-1"} and view["connection"]["state"] in ("connecting", "error")
    assert view["installer_id"] == x.carol["id"]
    # 同一员工同一平台只能一个；别的员工也不能用同一个 AppKey
    assert api(x, "POST", path, x.alice, ding, status=409)["code"] == "team_channel_already_connected"
    other = x.h.store.create_user(username="emp-b", password="x", kind="ai")
    with x.h.ctx.session() as s:
        s.add(tm.TeamEmployee(user_id=other["id"], space_id="tsp", owner_id=x.alice["id"], name="Bo", engine="codex",
                              model="m", access="space", starters_json=[], access_members_json=[], custom_env_json={},
                              mcp_config_json={}, created_at=iso(), updated_at=iso()))
    assert api(x, "POST", f"/v1/employees/{other['id']}/channels", x.alice, ding, status=409)["code"] == \
        "team_channel_app_in_use"
    # 密钥照 GitLab 令牌的口径存库，接口不回
    with x.h.ctx.session() as s:
        assert s.get(tm.TeamChannelInstallation, view["id"]).secrets_json == {"app_secret": "sk-1"}
    assert "sk-1" not in str(view) and "sk-1" not in str(api(x, "GET", "/v1/spaces/tsp/channels", x.alice))
    assert [c["channel_type"] for c in api(x, "GET", path, x.bob)] == ["test", "dingtalk"]
    listed = api(x, "GET", "/v1/spaces/tsp/channels?channel_type=dingtalk", x.bob)
    assert [c["id"] for c in listed] == [view["id"]] and listed[0]["can_manage"] is False
    # 断开：成员不行，所有者可以；断开后能重新连
    api(x, "DELETE", f"/v1/channels/{view['id']}", x.bob, status=403)
    api(x, "DELETE", f"/v1/channels/{view['id']}", x.alice)
    assert api(x, "GET", "/v1/spaces/tsp/channels?channel_type=dingtalk", x.alice) == []
    api(x, "POST", path, x.alice, ding)
    api(x, "GET", "/v1/spaces/tsp/channels", x.zed, status=404)


def test_non_ascii_weaver_callback_secret_does_not_break_later_connections() -> None:
    """有一条中文回调密钥的泛微连接后，再连别的泛微机器人照常判重，不报 500。"""
    x = setup()
    first = {"channel_type": "weaver", "config": {"robot_token": "tok-1", "callback_secret": "中文回调密钥一二三"}}
    api(x, "POST", f"/v1/employees/{x.emp}/channels", x.alice, first)
    other = x.h.store.create_user(username="emp-b", password="x", kind="ai")
    with x.h.ctx.session() as s:
        s.add(tm.TeamEmployee(user_id=other["id"], space_id="tsp", owner_id=x.alice["id"], name="Bo", engine="codex",
                              model="m", access="space", starters_json=[], access_members_json=[], custom_env_json={},
                              mcp_config_json={}, created_at=iso(), updated_at=iso()))
    path = f"/v1/employees/{other['id']}/channels"
    same = {"channel_type": "weaver", "config": {"robot_token": "tok-2", "callback_secret": "中文回调密钥一二三"}}
    assert api(x, "POST", path, x.alice, same, status=409)["code"] == "team_channel_app_in_use"
    api(x, "POST", path, x.alice, {"channel_type": "weaver", "config": {"robot_token": "tok-2",
                                                                         "callback_secret": "ascii-secret-2"}})


def test_private_employee_channels_hidden_from_others() -> None:
    x = setup(access="private")
    api(x, "GET", f"/v1/employees/{x.emp}/channels", x.bob, status=403)
    assert api(x, "GET", "/v1/spaces/tsp/channels", x.bob) == []
    assert len(api(x, "GET", "/v1/spaces/tsp/channels", x.carol)) == 1


def test_supervisor_connects_test_channel() -> None:
    x = setup()
    x.h.ctx.services["channels"].supervisor.reconcile()
    state = api(x, "GET", f"/v1/employees/{x.emp}/channels", x.alice)[0]["connection"]
    assert state == {"state": "connected", "error": ""}
    x.h.ctx.services["channels"].supervisor.stop_all()


# ---------------------------------------------------------------------------
# 入站流水线
# ---------------------------------------------------------------------------


def test_binding_then_message_runs_and_reply_goes_back() -> None:
    x = setup()
    res = inbound(x, "hello", mid="m-a")
    assert res["outcome"] == "needs_binding" and res["binding_url"].startswith("http://cp.test/team/channel-bind?token=")
    assert inbound(x, "hello", mid="m-a")["drop_reason"] == "duplicate"  # 重投不再发绑定链接
    assert len(outbox(x)) == 1
    page = x.h.client.get("/team/channel-bind?token=abc</script>")
    assert page.status_code == 200 and "abc\\u003c/script>" in page.text
    token = re.search(r"token=([\w-]+)", outbox(x)[0]["text"]).group(1)
    bad = x.h.client.post("/team/channel-bind", json={"token": token, "username": "alice", "password": "nope"})
    assert bad.status_code == 401
    good = x.h.client.post("/team/channel-bind", json={"token": token, "username": "alice", "password": "pw-alice"})
    assert good.status_code == 200 and "Alice" in good.json()["result"]["message"]
    again = x.h.client.post("/team/channel-bind", json={"token": token, "username": "alice", "password": "pw-alice"})
    assert again.json()["code"] == "team_channel_binding_expired"

    res = inbound(x, "帮我看看", mid="m-b")
    assert res["outcome"] == "ingested"
    with x.h.ctx.session() as s:
        chat = s.get(tm.TeamChat, res["chat_id"])
        assert (chat.user_id, chat.employee_id) == (x.alice["id"], x.emp)
        msgs = list(s.scalars(select(tm.TeamChatMessage).where(tm.TeamChatMessage.chat_id == chat.id)))
        assert [(m.role, m.content) for m in msgs] == [("user", "帮我看看")]
    # 同一会话接着发进同一段对话
    assert inbound(x, "还有", mid="m-c")["chat_id"] == res["chat_id"]
    finish(x, res["run_id"], "**结果**")
    sent = outbox(x)[-1]
    assert (sent["text"], sent["chat_id"], sent["reply_to"]) == ("**结果**", "c-1", "m-b")
    with x.h.ctx.session() as s:
        assert s.get(tm.TeamChannelRunDelivery, res["run_id"]).status == "sent"


@pytest.mark.parametrize("platform", ("dingtalk", "weaver"))
def test_router_logs_committed_channel_and_run_ids_without_message_text(platform: str, caplog) -> None:
    x = setup()
    bind(x, "u-alice", x.alice)
    services = x.h.ctx.services
    with x.h.ctx.session() as session:
        inst = session.get(tm.TeamChannelInstallation, x.inst)
        inst.channel_type = platform
    router = services["channels"]
    private_text = "message contents must not appear in the route log"
    msg = ce.InboundMessage(installation_id=x.inst, message_id="trace-message", chat_id="conversation",
                            sender_id="u-alice", chat_type="p2p", text=private_text)
    caplog.clear()  # 绑定账号本身也会产生一条路由记录。
    with caplog.at_level(logging.INFO, logger=ce.log.name):
        receipt = router.handle(msg)
        duplicate = router.handle(msg)
    entries = [json.loads(record.getMessage().split(" ", 1)[1]) for record in caplog.records
               if record.getMessage().startswith("channel.inbound_route ")]
    assert [row["outcome"] for row in entries] == ["ingested", "dropped"]
    assert entries[0]["channel"] == platform and entries[0]["message_id"] == "trace-message"
    assert entries[0]["chat_id"] == receipt.chat_id and entries[0]["run_id"] == receipt.run_id
    assert entries[0]["route_id"] and private_text not in caplog.text
    assert duplicate.drop_reason == "duplicate" and entries[1]["run_id"] is None


def test_rebound_platform_account_does_not_continue_previous_persons_chat() -> None:
    """同一个平台账号改绑给了另一个人：私聊另开一段对话，不接着写进前一个人的私人对话。"""
    x = setup()
    bind(x, "u-shared", x.alice)
    first = inbound(x, "alice 的私事", sender="u-shared")
    assert first["outcome"] == "ingested"
    with x.h.ctx.session() as s:  # 第二张绑定链接被 bob 兑换（channels.py 覆盖 user_id）
        row = s.get(tm.TeamChannelUserBinding, (x.inst, "u-shared"))
        row.user_id = x.bob["id"]
    second = inbound(x, "bob 的私事", sender="u-shared")
    assert second["outcome"] == "ingested" and second["chat_id"] != first["chat_id"]
    with x.h.ctx.session() as s:
        assert s.get(tm.TeamChat, second["chat_id"]).user_id == x.bob["id"]
        old = [m.content for m in s.scalars(select(tm.TeamChatMessage).where(
            tm.TeamChatMessage.chat_id == first["chat_id"]))]
    assert old == ["alice 的私事"]


def test_reply_images_shown_inline_are_sent_as_files_and_named_in_text() -> None:
    """回复正文里内联的图（这次运行传的）：聊天工具认不得 attachment:// 链接，正文换成「[图片：名]」、图当文件发；
    别处的 id 不发、原样留着。"""
    from awb_cp.team.channel_engine import _inline_images

    x = setup()
    bind(x, "u-alice", x.alice)
    res = inbound(x, "画个图", mid="m-img")
    assert res["outcome"] == "ingested", res
    poll = x.h.client.post("/team/node/v1/poll", json={"resources": None, "runs": []}, headers=x.h.default_node["headers"])
    dispatch = next(c["run"] for c in poll.json()["result"]["commands"]
                    if c.get("type") == "run" and c["run"]["run_id"] == res["run_id"])
    token = dispatch["run_token"]
    r = x.h.client.post("/team/node/v1/tool", json={"token": token, "name": "attachment_upload", "args": {
        "content": "png", "filename": "cat.png", "content_type": "image/png"}}, headers=x.h.default_node["headers"])
    cat = r.json()["result"]["blob_id"]
    text = f"看图 ![猫](attachment://{cat}) 还有 ![别处](attachment://tblob_other)"
    with x.h.ctx.session() as s:
        new_text, files = _inline_images(s, text, res["run_id"])
    assert new_text == "看图 [图片：cat.png] 还有 ![别处](attachment://tblob_other)"
    assert [(f.blob_id, f.filename) for f in files] == [(cat, "cat.png")]
    finish(x, res["run_id"], f"看图 ![猫](attachment://{cat})", dispatch=dispatch)
    assert outbox(x)[-1]["text"] == "看图 [图片：cat.png]"


def test_message_that_cannot_start_a_run_is_not_left_in_the_chat(monkeypatch: pytest.MonkeyPatch) -> None:
    """发进对话却起不了运行（员工这会儿接不了）：用户收到「暂时处理不了」，消息和附件不留在对话里。"""
    x = setup()
    bind(x, "u-alice", x.alice)
    runs = x.h.ctx.services["runs"]
    monkeypatch.setattr(runs, "enqueue", lambda *a, **kw: {"run_id": None, "reason": "team_employee_offline"})
    res = inbound(x, "现在帮我看看", mid="m-off", media=[{"filename": "a.txt", "data_b64": "eA=="}])
    assert res["outcome"] != "ingested"
    with x.h.ctx.session() as s:
        assert s.query(tm.TeamChatMessage).filter(tm.TeamChatMessage.content.contains("现在帮我看看")).count() == 0
        assert s.query(tm.TeamAttachment).count() == 0 and s.query(tm.TeamBlob).count() == 0


@pytest.mark.parametrize(("reason", "text"), [
    ("ssh_disabled", ce.SSH_DISABLED_TEXT),
    ("target_unavailable", ce.TARGET_UNAVAILABLE_TEXT),
    (None, ce.CHAT_INTERNAL_ERROR_TEXT),  # enqueue 没给原因：内部错误，不说「不在线」
])
def test_chat_refusal_says_why(monkeypatch: pytest.MonkeyPatch, reason: str | None, text: str) -> None:
    x = setup()
    bind(x, "u-alice", x.alice)
    runs = x.h.ctx.services["runs"]
    monkeypatch.setattr(runs, "enqueue", lambda *a, **kw: {"run_id": None, "reason": reason})
    res = inbound(x, "现在帮我看看")
    assert res["outcome"] != "ingested" and outbox(x)[-1]["text"] == text


def test_chat_command_pending_is_not_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    x = setup()
    bind(x, "u-alice", x.alice)

    def pending(*_a: object, **_kw: object) -> dict:
        raise TeamConflict("a chat control command is pending", "team_chat_command_pending")

    monkeypatch.setattr(x.h.ctx.services["runs"], "enqueue", pending)
    assert inbound(x, "现在帮我看看")["outcome"] == "command_pending"
    assert outbox(x)[-1]["text"] == ce.COMMAND_PENDING_TEXT


@pytest.mark.parametrize(("error", "text"), [
    (TeamError("no node", "agent_unavailable", status=422), ce.AGENT_OFFLINE_TEXT),
    (TeamError("boom", "team_something_odd"), ce.ISSUE_DISPATCH_FAILED_TEXT),
    (TeamForbidden("no", "invocation_not_allowed"), ce.INVOKE_DENIED_TEXT),
])
def test_issue_refusal_says_why(monkeypatch: pytest.MonkeyPatch, error: Exception, text: str) -> None:
    x = setup()
    bind(x, "u-alice", x.alice)

    def refuse(*_a: object, **_kw: object) -> None:
        raise error

    monkeypatch.setattr(ce, "create_issue", refuse)
    res = inbound(x, "/issue 修登录")
    assert res["outcome"] != "ingested" and outbox(x)[-1]["text"] == text
    with x.h.ctx.session() as s:
        assert s.query(tm.TeamIssue).count() == 0


def test_failed_run_reports_failure() -> None:
    x = setup()
    bind(x, "u-alice", x.alice)
    res = inbound(x, "q")
    with x.h.ctx.session() as s:
        s.get(tm.TeamRun, res["run_id"]).max_attempts = 1
    finish(x, res["run_id"], "boom", status="fail")
    assert outbox(x)[-1]["text"] == "⚠️ boom"


def test_expired_binding_token_rejected() -> None:
    x = setup()
    inbound(x, "hello")
    token = re.search(r"token=([\w-]+)", outbox(x)[0]["text"]).group(1)
    with x.h.ctx.session() as s:
        for row in s.scalars(select(tm.TeamChannelBindingToken)):
            row.expires_at = iso_after(-1)
    r = x.h.client.post("/team/channel-bind", json={"token": token, "username": "alice", "password": "pw-alice"})
    assert r.json()["code"] == "team_channel_binding_expired"


def test_group_needs_mention_and_belongs_to_installer() -> None:
    x = setup()
    bind(x, "u-bob", x.bob)
    assert inbound(x, "闲聊", sender="u-bob", chat="g-1", chat_type="group")["drop_reason"] == "not_addressed"
    res = inbound(x, "总结一下", sender="u-bob", chat="g-1", chat_type="group", addressed=True)
    assert res["outcome"] == "ingested"
    with x.h.ctx.session() as s:
        chat = s.get(tm.TeamChat, res["chat_id"])
        assert chat.user_id == x.alice["id"]  # 群会话归连接机器人的人
        msg = s.scalar(select(tm.TeamChatMessage).where(tm.TeamChatMessage.chat_id == chat.id))
        assert msg.content == "Bob：总结一下"
        assert s.get(tm.TeamRun, res["run_id"]).originator_user_id == x.bob["id"]
    # 没绑定的人在群里 @：绑定链接私聊发给他本人
    assert inbound(x, "hi", sender="u-new", chat="g-1", chat_type="group", addressed=True)["outcome"] == "needs_binding"
    assert outbox(x)[-1]["direct_user_id"] == "u-new"


def test_help_replies_once_without_creating_or_changing_a_chat() -> None:
    x = setup()
    assert inbound(x, "/help")["outcome"] == "needs_binding"
    bind(x, "u-alice", x.alice)
    assert inbound(x, "/help", chat="g", chat_type="group")["drop_reason"] == "not_addressed"
    assert inbound(x, "/help", chat="g", chat_type="group", addressed=True, mid="help-g")["outcome"] == "help"
    assert inbound(x, "/help", chat="g", chat_type="group", addressed=True, mid="help-g")["drop_reason"] == "duplicate"
    replies = [r for r in outbox(x) if r["text"] == ce.HELP_TEXT]
    assert len(replies) == 1 and replies[0]["reply_to"] == "help-g"
    assert all(command in replies[0]["text"] for command in ("/help", "/new", "/clear", "/issue"))
    with x.h.ctx.session() as s:
        assert s.scalar(select(tm.TeamChat)) is None
        assert s.scalar(select(tm.TeamRun)) is None

    started = inbound(x, "/new /help 写进新对话")
    assert started["outcome"] == "ingested"
    assert inbound(x, "/clear")["outcome"] == "fresh_pending"
    assert inbound(x, "/help")["outcome"] == "help"
    with x.h.ctx.session() as s:
        binding = s.scalars(select(tm.TeamChannelChatBinding)).one()
        assert binding.chat_id == started["chat_id"] and binding.pending_fresh
        message = s.scalars(select(tm.TeamChatMessage)).one()
        assert message.content == "/help 写进新对话"
    followed = inbound(x, "/helper")
    assert followed["outcome"] == "ingested" and followed["chat_id"] == started["chat_id"]
    with x.h.ctx.session() as s:
        assert s.get(tm.TeamRun, followed["run_id"]).force_fresh_session


def test_new_and_clear_commands() -> None:
    x = setup()
    bind(x, "u-alice", x.alice)
    first = inbound(x, "q1")
    started = inbound(x, "/new")
    assert started["outcome"] == "chat_started" and started["chat_id"] != first["chat_id"]
    assert outbox(x)[-1]["text"] == ce.CHAT_STARTED_TEXT
    nxt = inbound(x, "q2")
    assert nxt["chat_id"] == started["chat_id"]
    with_body = inbound(x, "/new 换个话题")
    assert with_body["outcome"] == "ingested" and with_body["chat_id"] not in (first["chat_id"], started["chat_id"])

    assert inbound(x, "/clear")["outcome"] == "fresh_pending"
    fresh = inbound(x, "从头来")
    plain = inbound(x, "接着")
    inline = inbound(x, "/clear 直接开新会话")
    with x.h.ctx.session() as s:
        assert s.get(tm.TeamRun, fresh["run_id"]).force_fresh_session is True
        assert s.get(tm.TeamRun, plain["run_id"]).force_fresh_session is False
        run = s.get(tm.TeamRun, inline["run_id"])
        assert run.force_fresh_session is True
        msg = s.scalar(select(tm.TeamChatMessage).where(tm.TeamChatMessage.run_id == run.id))
        assert msg.content == "直接开新会话"


def test_clear_starts_a_new_context_for_chat_history() -> None:
    """/clear 之后数字员工翻聊天记录只看得到新上下文：之前的消息和 /clear 之后才跑完的旧回复都不给；桌面里照样看得到
    （Multica channel context revision + ListChatMessagesPageForChannelContext）。"""
    from awb_cp.team.chat import _tool_page, history_page

    x = setup()
    bind(x, "u-alice", x.alice)
    old = inbound(x, "旧问题")
    new = inbound(x, "/clear 新问题")
    assert new["chat_id"] == old["chat_id"]
    finish(x, old["run_id"], "旧回答")  # /clear 之后才跑完
    finish(x, new["run_id"], "新回答")
    with x.h.ctx.session() as s:
        chat = s.get(tm.TeamChat, new["chat_id"])
        binding = s.scalar(select(tm.TeamChannelChatBinding))
        assert binding.context_since and binding.context_start_message_id
        seen = [(m["role"], m["content"]) for m in _tool_page(s, chat, {})["messages"]]
        assert seen == [("user", "新问题"), ("assistant", "新回答")], seen
        everything = [m["content"] for m in history_page(s, chat.id, before=None, limit=50)["messages"]]
        assert {"旧问题", "旧回答", "新问题", "新回答"} <= set(everything)
    # /new 开的新对话从头算
    inbound(x, "/new")
    with x.h.ctx.session() as s:
        binding = s.scalar(select(tm.TeamChannelChatBinding))
        assert binding.chat_id != new["chat_id"] and binding.context_since


def test_issue_command_creates_assigned_issue_outside_chat() -> None:
    x = setup()
    bind(x, "u-alice", x.alice)
    assert inbound(x, "/issue")["outcome"] == "issue_usage"
    assert outbox(x)[-1]["text"] == ce.ISSUE_USAGE_TEXT
    res = inbound(x, "/issue 修登录\n登录页白屏")
    assert res["issue_identifier"] == "S-1"
    # 编号是打开这个任务的桌面深链（Multica issueLabel）
    assert re.fullmatch(r"✅ 已创建任务 \[S-1\]\(beatrice://team/tsp/issues/tiss_\w+\)：修登录", outbox(x)[-1]["text"])
    with x.h.ctx.session() as s:
        issue = s.scalar(select(tm.TeamIssue))
        assert (issue.title, issue.description, issue.assignee_type, issue.assignee_id, issue.origin_type,
                issue.origin_id) == ("修登录", "登录页白屏", "employee", x.emp, "channel", x.inst)
        assert s.scalar(select(tm.TeamChatMessage)) is None  # 不进对话
    dup = inbound(x, "/issue 修登录")
    assert dup["issue_duplicate"] is True and re.fullmatch(
        r"⚠️ 没有新建：已有进行中的任务 \[S-1\]\(beatrice://team/tsp/issues/tiss_\w+\)：修登录", outbox(x)[-1]["text"])


def test_permission_and_membership_outcomes() -> None:
    x = setup(access="private")
    bind(x, "u-bob", x.bob)
    assert inbound(x, "hi", sender="u-bob")["outcome"] == "invoke_denied"
    assert "没有权限" in outbox(x)[-1]["text"]
    # 绑到不在空间里的人
    bind(x, "u-zed", x.zed)
    sent = len(outbox(x))
    assert inbound(x, "hi", sender="u-zed")["drop_reason"] == "non_member"
    assert len(outbox(x)) == sent  # 普通消息被丢不出声；只有 /issue 回拒绝（Multica droppedReplyText）
    assert inbound(x, "/issue 修登录", sender="u-zed")["drop_reason"] == "non_member"
    assert outbox(x)[-1]["text"] == ce.ISSUE_NOT_MEMBER_TEXT
    with x.h.ctx.session() as s:
        reasons = [r.reason for r in s.scalars(select(tm.TeamChannelInboundAudit))]
    assert "invoke_denied" in reasons and "non_member" in reasons


def test_archived_employee_and_revoked_installation() -> None:
    x = setup()
    bind(x, "u-alice", x.alice)
    api(x, "POST", f"/v1/employees/{x.emp}/archive", x.alice)
    assert inbound(x, "hi")["outcome"] == "agent_archived"
    assert outbox(x)[-1]["text"] == ce.ARCHIVED_TEXT
    api(x, "DELETE", f"/v1/channels/{x.inst}", x.alice)
    assert inbound(x, "hi")["drop_reason"] == "revoked_installation"


def test_media_becomes_chat_attachment() -> None:
    x = setup()
    bind(x, "u-alice", x.alice)
    data = base64.b64encode(b"\x89PNG fake").decode()
    res = inbound(x, "看图", media=[{"filename": "a.png", "content_type": "image/png", "data_b64": data}])
    with x.h.ctx.session() as s:
        msg = s.scalar(select(tm.TeamChatMessage).where(tm.TeamChatMessage.run_id == res["run_id"]))
        att = s.scalar(select(tm.TeamAttachment).where(tm.TeamAttachment.chat_message_id == msg.id))
        assert (att.filename, att.content_type, att.uploader_id) == ("a.png", "image/png", x.alice["id"])


def test_wrong_test_secret_is_not_found() -> None:
    x = setup()
    r = x.h.client.post(f"/team/hooks/channel-test/{x.inst}/inbound", headers={"X-Channel-Test-Secret": "nope"},
                        json={"chat_id": "c", "sender_id": "s", "text": "t"})
    assert r.status_code == 404


def test_space_delete_cleans_channel_rows() -> None:
    x = setup()
    bind(x, "u-alice", x.alice)
    inbound(x, "q")
    api(x, "DELETE", "/v1/spaces/tsp", x.alice)
    with x.h.ctx.session() as s:
        for model in (tm.TeamChannelInstallation, tm.TeamChannelUserBinding, tm.TeamChannelBindingToken,
                      tm.TeamChannelChatBinding, tm.TeamChannelInboundDedup, tm.TeamChannelInboundAudit,
                      tm.TeamChannelRunDelivery):
            assert s.scalar(select(model)) is None, model.__tablename__


def test_command_parsers_match_multica() -> None:
    assert ce.parse_control_command("/new") == ("new", "")
    assert ce.parse_control_command("\n  /clear  hi\nthere\n") == ("clear", "hi\nthere")
    assert ce.parse_control_command("/newer") is None
    assert ce.parse_control_command("say /new") is None
    assert ce.parse_issue_command("/issue  标题 \n描述\n\n") == ("标题", "描述")
    assert ce.parse_issue_command("/issues x") is None
    assert ce.parse_issue_command("/issue") == ("", "")


def test_channel_tools_for_a_person() -> None:
    x = setup()
    token = api(x, "POST", "/v1/me/solo-token", x.alice, {"session_id": "s-1"})["token"]

    def call(name, args, status=200):
        r = x.h.client.post("/team/node/v1/tool", json={"token": token, "name": name, "args": {"space": "tsp", **args}},
                            headers=x.h.default_node["headers"])
        assert r.status_code == status, r.text
        return r.json().get("result") if status == 200 else r.json()

    listed = call("employee_channel_list", {"employee_id": x.emp})
    assert [c["channel_type"] for c in listed["channels"]] == ["test"]
    assert {t["type"]: t["callback_url"] for t in listed["available_types"]} == {
        "dingtalk": "", "weaver": "http://cp.test/team/hooks/weaver/callback"}
    view = call("employee_channel_connect", {"employee_id": "Eve", "channel_type": "dingtalk",
                                             "config": {"app_key": "ak-9", "app_secret": "sk-9"}})
    assert view["config"] == {"app_key": "ak-9"} and "sk-9" not in str(view)
    assert call("employee_channel_disconnect", {"channel_id": view["id"]}) == {"disconnected": view["id"]}
    assert [c["channel_type"] for c in call("employee_channel_list", {"employee_id": x.emp})["channels"]] == ["test"]
    assert call("employee_channel_disconnect", {"channel_id": view["id"]}, status=404)["code"] == "team_channel_not_found"
