"""聊天工具渠道的对外接口（ADR-0043）：连接 / 断开机器人、账号绑定页、lab 测试渠道。引擎见 channel_engine。

管理端「聊天工具渠道」按平台打开；``GET /v1/channels/config`` 只列打开了的平台，一个都没开时 ``enabled: false``，
桌面据此藏起入口。没打开的平台不能新连，已有连接不列出、消息不处理，重新打开后照旧。
权限照 Multica 钉钉：员工所有者或团队空间 owner / admin 能连接、断开；能看到这名员工的人能看连接。
"""

from __future__ import annotations

import base64
import binascii
import hmac
import json
import threading
from typing import Any

from fastapi import APIRouter, Body, Depends, Header, Query
from fastapi.responses import HTMLResponse
from sqlalchemy import delete, select
from sqlalchemy.orm import Session

from awb_cp.service import (
    CHANNEL_PLATFORMS,
    AccountNotProvisionedError,
    ControlPlaneError,
    LdapUnavailableError,
    LoginError,
)
from awb_cp.team import channel_dingtalk
from awb_cp.team import channel_engine as ce
from awb_cp.team import channel_feishu
from awb_cp.team import channel_weaver
from awb_cp.team import models as tm
from awb_cp.team.core import (
    check_len,
    ACTOR_MEMBER,
    TeamConflict,
    TeamContext,
    TeamError,
    TeamForbidden,
    TeamNotFound,
    wake_job,
    can_manage_employee,
    can_view_employee,
    iso,
    iso_after,
    member_role,
    new_id,
    ok,
    parse_iso,
    publish,
    require_member,
    sha256_hex,
    user_dependency,
)



def _employee(session: Session, employee_id: str, user_id: str) -> tm.TeamEmployee:
    employee = session.get(tm.TeamEmployee, employee_id)
    if employee is None or employee.deleted_at or member_role(session, employee.space_id, user_id) is None:
        raise TeamNotFound("digital employee not found", "team_employee_not_found")
    if not can_view_employee(session, employee, user_id):
        raise TeamForbidden("you do not have access to this digital employee", "team_employee_access_forbidden")
    return employee


def _view(session: Session, inst: tm.TeamChannelInstallation, user_id: str, supervisor: ce.Supervisor) -> dict[str, Any]:
    employee = session.get(tm.TeamEmployee, inst.employee_id)
    manage = employee is not None and can_manage_employee(session, employee, user_id)
    # 关联到这个机器人的平台账号 id 只给能管的人看（Multica bound_dingtalk_user_ids）
    bound = sorted(session.scalars(select(tm.TeamChannelUserBinding.external_user_id).where(
        tm.TeamChannelUserBinding.installation_id == inst.id))) if manage else []
    # 泛微：机器人聊过的群（multica fork ListWeaverGroupChatIDs + GroupDirectory），没读到名字的 name 为空
    groups = []
    if inst.channel_type == channel_weaver.TYPE:
        ids = sorted(session.scalars(select(tm.TeamChannelChatBinding.external_chat_id).where(
            tm.TeamChannelChatBinding.installation_id == inst.id, tm.TeamChannelChatBinding.chat_type == ce.GROUP)))
        names = channel_weaver.GROUPS.lookup(ids) if ids else {}
        groups = [{"group_id": g, "name": names.get(g, "")} for g in ids]
    return {
        "id": inst.id, "space_id": inst.space_id, "employee_id": inst.employee_id, "channel_type": inst.channel_type,
        "config": dict(inst.config_json or {}), "bot_name": inst.bot_name,
        "bot_identity_issue": inst.bot_identity_issue, "bound_user_ids": bound, "groups": groups,
        "installer_id": inst.installer_id,
        "created_at": inst.created_at, "connection": supervisor.state(inst), "can_manage": manage,
    }


def _callback_url(ctx: TeamContext, channel_type: str) -> str:
    """泛微 E10 机器人「自定义回调」要填的地址；钉钉走 Stream 长连接，不用回调。"""
    return f"{ctx.service.public_base_url()}/team/hooks/weaver/callback" if channel_type == "weaver" else ""


def _publish_changed(session: Session, inst: tm.TeamChannelInstallation, actor_id: str) -> None:
    wake_job(session, "channel-supervisor")
    publish(session, "channel:changed", {"installation_id": inst.id, "employee_id": inst.employee_id,
                                         "channel_type": inst.channel_type},
            space_id=inst.space_id, actor_type=ACTOR_MEMBER, actor_id=actor_id)


def _normalize_values(channel_type: str, values: Any) -> dict[str, Any]:
    if not isinstance(values, dict):
        raise TeamError("config must be an object", "team_invalid")
    normalized = dict(values)
    if channel_type == "feishu" and not normalized.get("app_key") and normalized.get("app_id"):
        normalized["app_key"] = normalized["app_id"]
    return normalized


def _create_installation(session: Session, ctx: TeamContext, employee: tm.TeamEmployee, installer_id: str,
                         channel_type: str, values: Any) -> tm.TeamChannelInstallation:
    spec = ce.SPECS.get(channel_type)
    if spec is None:
        raise TeamError(f"unsupported channel type {channel_type!r}", "team_channel_type_invalid")
    if channel_type not in ce.active_types(ctx):
        raise TeamError(f"{channel_type} is not enabled by the administrator", "team_channel_type_disabled")
    if employee.archived_at:
        raise TeamConflict("this digital employee is archived", "team_employee_archived")
    normalized = _normalize_values(channel_type, values)
    public, secrets = {}, {}
    for f in spec.fields:
        value = str(normalized.get(f.key) or "").strip()
        if len(value) < f.min_len:
            raise TeamError(f"{f.key} is required (at least {f.min_len} characters)", "team_channel_field_invalid",
                            data={"field": f.key})
        (secrets if f.secret else public)[f.key] = check_len(value, f.key, 1024, "team_channel_field_invalid")
    if channel_type == "feishu":
        region = str(normalized.get("region") or "").strip().lower()
        if region in ("feishu", "lark"):
            public["region"] = region
    validate = ce.VALIDATORS.get(channel_type)
    if validate is not None:
        try:
            validate({**public, **secrets})
        except ValueError as error:
            raise TeamError(str(error), "team_channel_credentials_invalid") from error
    route = str(normalized[spec.route_field]).strip()
    app_id = spec.route(route)
    active = select(tm.TeamChannelInstallation).where(tm.TeamChannelInstallation.status == "active",
                                                      tm.TeamChannelInstallation.channel_type == channel_type)
    if session.scalar(active.where(tm.TeamChannelInstallation.employee_id == employee.user_id)) is not None:
        raise TeamConflict("this digital employee is already connected; disconnect it first",
                           "team_channel_already_connected")
    if session.scalar(active.where(tm.TeamChannelInstallation.app_id == app_id)) is not None:
        raise TeamConflict(f"another digital employee already uses this {spec.route_field}",
                           "team_channel_app_in_use", data={"field": spec.route_field})
    for key in spec.unique:
        # 按字节比：compare_digest 只收 ASCII 的 str，有一条中文密钥就会让之后所有新连接报 500
        if any(hmac.compare_digest(str((row.secrets_json or {}).get(key) or "").encode(), str(secrets[key]).encode())
               for row in session.scalars(active)):
            raise TeamConflict(f"another digital employee already uses this {key}", "team_channel_app_in_use",
                               data={"field": key})
    now = iso()
    inst = tm.TeamChannelInstallation(
        id=new_id("tchi"), space_id=employee.space_id, employee_id=employee.user_id, channel_type=channel_type,
        app_id=app_id, config_json=public, secrets_json=secrets, bot_name="", installer_id=installer_id,
        status="active", created_at=now, updated_at=now)
    session.add(inst)
    session.flush()
    _publish_changed(session, inst, installer_id)
    return inst


def connect(session: Session, ctx: TeamContext, employee: tm.TeamEmployee, user_id: str,
            channel_type: str, values: Any) -> tm.TeamChannelInstallation:
    if channel_type not in ce.SPECS:
        raise TeamError(f"unsupported channel type {channel_type!r}", "team_channel_type_invalid")
    if channel_type not in ce.active_types(ctx):
        raise TeamError(f"{channel_type} is not enabled by the administrator", "team_channel_type_disabled")
    if not can_manage_employee(session, employee, user_id):
        raise TeamForbidden("only the employee owner or a team space owner / admin can connect it",
                            "team_channel_manage_forbidden")
    return _create_installation(session, ctx, employee, user_id, channel_type, values)


def _admin_installation_view(session: Session, inst: tm.TeamChannelInstallation, ctx: TeamContext) -> dict[str, Any]:
    supervisor = ctx.services.get("channel_supervisor")
    employee = session.get(tm.TeamEmployee, inst.employee_id)
    space = session.get(tm.TeamSpace, inst.space_id)
    bound_count = len(list(session.scalars(select(tm.TeamChannelUserBinding.external_user_id).where(
        tm.TeamChannelUserBinding.installation_id == inst.id))))
    conn = supervisor.state(inst) if supervisor is not None else {"state": "connecting", "error": ""}
    return {
        "id": inst.id,
        "space_id": inst.space_id,
        "space_name": space.name if space is not None else "",
        "employee_id": inst.employee_id,
        "employee_name": employee.name if employee is not None else "",
        "channel_type": inst.channel_type,
        "app_id": inst.app_id,
        "config": dict(inst.config_json or {}),
        "bot_name": inst.bot_name,
        "bound_user_count": bound_count,
        "created_at": inst.created_at,
        "connection": conn,
    }


def admin_list_installations(ctx: TeamContext) -> dict[str, Any]:
    """管理端机器人连接列表 + 可接机器人的活跃数字员工。"""
    enabled = ctx.service.channel_enabled_types()
    with ctx.session() as session:
        rows = list(session.scalars(select(tm.TeamChannelInstallation).where(
            tm.TeamChannelInstallation.status == "active",
            tm.TeamChannelInstallation.channel_type.in_(list(CHANNEL_PLATFORMS)),
        ).order_by(tm.TeamChannelInstallation.created_at)))
        spaces = {s.id: s.name for s in session.scalars(select(tm.TeamSpace))}
        employees = [
            {
                "id": emp.user_id,
                "name": emp.name,
                "space_id": emp.space_id,
                "space_name": spaces.get(emp.space_id, ""),
                "owner_id": emp.owner_id,
            }
            for emp in session.scalars(select(tm.TeamEmployee).where(
                tm.TeamEmployee.deleted_at.is_(None),
                tm.TeamEmployee.archived_at.is_(None),
            ).order_by(tm.TeamEmployee.name))
        ]
        return {
            "enabled_types": [t for t in CHANNEL_PLATFORMS if t in enabled],
            "installations": [_admin_installation_view(session, row, ctx) for row in rows],
            "employees": employees,
        }


def admin_connect_installation(ctx: TeamContext, employee_id: str, channel_type: str, config: Any) -> dict[str, Any]:
    with ctx.session() as session:
        employee = session.get(tm.TeamEmployee, employee_id)
        if employee is None or employee.deleted_at:
            raise TeamNotFound("digital employee not found", "team_employee_not_found")
        installer_id = employee.owner_id or ""
        if not installer_id or member_role(session, employee.space_id, installer_id) is None:
            owner_row = session.scalar(select(tm.TeamMember.user_id).where(
                tm.TeamMember.space_id == employee.space_id,
                tm.TeamMember.role.in_(("owner", "admin")),
            ))
            installer_id = owner_row or installer_id or "admin"
        inst = _create_installation(session, ctx, employee, installer_id, channel_type, config)
        return _admin_installation_view(session, inst, ctx)


def admin_disconnect_installation(ctx: TeamContext, installation_id: str) -> dict[str, Any]:
    with ctx.session() as session:
        inst = session.get(tm.TeamChannelInstallation, installation_id)
        if inst is None or inst.status != "active":
            raise TeamNotFound("channel connection not found", "team_channel_not_found")
        inst.status, inst.revoked_at, inst.updated_at = "revoked", iso(), iso()
        _publish_changed(session, inst, "admin")
        return {"disconnected": installation_id}


# ---------------------------------------------------------------------------
# 绑定页
# ---------------------------------------------------------------------------

_BIND_PAGE = """<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>关联 Beatrice 账号</title>
<style>
body{font-family:system-ui,-apple-system,"Segoe UI",sans-serif;margin:0;padding:48px 20px;color:#222;background:#f6f6f7}
main{max-width:360px;margin:0 auto;background:#fff;border-radius:12px;padding:28px;box-shadow:0 1px 3px rgba(0,0,0,.08)}
h1{font-size:20px;margin:0 0 8px}p{color:#666;font-size:14px;line-height:1.6;margin:0 0 20px}
label{display:block;font-size:13px;margin:12px 0 6px}input{width:100%;box-sizing:border-box;padding:9px 10px;
border:1px solid #ccc;border-radius:8px;font-size:15px}button{margin-top:20px;width:100%;padding:10px;border:0;
border-radius:8px;background:#222;color:#fff;font-size:15px;cursor:pointer}button:disabled{opacity:.5}
#msg{margin-top:16px;font-size:14px}#msg.err{color:#c62828}#msg.ok{color:#2e7d32}
</style></head><body><main>
<h1>关联 Beatrice 账号</h1>
<p>用你的 Beatrice 账号登录，把聊天工具里的账号和它关联起来。关联后回到聊天里直接发消息即可。</p>
<form id="f"><label for="u">账号</label><input id="u" autocomplete="username" required>
<label for="p">密码</label><input id="p" type="password" autocomplete="current-password" required>
<button id="b">登录并关联</button></form><div id="msg"></div></main>
<script>
const token = __TOKEN__;
document.getElementById("f").addEventListener("submit", async (e) => {
  e.preventDefault();
  const b = document.getElementById("b"), m = document.getElementById("msg");
  b.disabled = true; m.textContent = ""; m.className = "";
  try {
    const r = await fetch("channel-bind", {method: "POST", headers: {"Content-Type": "application/json"},
      body: JSON.stringify({token, username: document.getElementById("u").value,
                            password: document.getElementById("p").value})});
    const j = await r.json();
    if (r.ok) { m.className = "ok"; m.textContent = j.result.message; document.getElementById("f").remove(); }
    else { m.className = "err"; m.textContent = j.message || "关联失败"; b.disabled = false; }
  } catch (err) { m.className = "err"; m.textContent = "网络错误，请重试"; b.disabled = false; }
});
</script></body></html>"""


def redeem_binding(ctx: TeamContext, token: str, username: str, password: str) -> dict[str, Any]:
    """用 Beatrice 账号密码兑现绑定链接（Multica binding token redeem）。"""
    with ctx.session() as session:
        row = session.get(tm.TeamChannelBindingToken, sha256_hex(token)) if token else None
        expires = parse_iso(row.expires_at) if row else None
        if row is None or row.used_at or expires is None or expires < parse_iso(iso()):
            raise TeamError("这个链接已失效，请回到聊天里再发一条消息获取新链接。", "team_channel_binding_expired")
        inst = session.get(tm.TeamChannelInstallation, row.installation_id)
        if inst is None or inst.status != "active":
            raise TeamError("这个机器人已经断开连接。", "team_channel_binding_expired")
    try:
        user = ctx.service.password_login(username=username, password=password)["user"]
    except AccountNotProvisionedError as error:
        raise TeamError("域账号还没在 Beatrice 开号，请找管理员开通。", "team_channel_login_failed", status=401) from error
    except LoginError as error:
        raise TeamError("账号或密码不对。", "team_channel_login_failed", status=401) from error
    except LdapUnavailableError as error:
        raise TeamError("域账号服务暂时连不上，请稍后再试。", "team_channel_login_failed", status=503) from error
    except ControlPlaneError as error:
        raise TeamError(str(error), "team_channel_login_failed", status=401) from error
    with ctx.session() as session:
        row = session.get(tm.TeamChannelBindingToken, sha256_hex(token))
        if row is None or row.used_at:
            raise TeamError("这个链接已失效，请回到聊天里再发一条消息获取新链接。", "team_channel_binding_expired")
        row.used_at = iso()
        binding = session.get(tm.TeamChannelUserBinding, (row.installation_id, row.external_user_id))
        if binding is None:
            session.add(tm.TeamChannelUserBinding(installation_id=row.installation_id,
                                                  external_user_id=row.external_user_id, space_id=row.space_id,
                                                  user_id=user["id"], created_at=iso()))
        else:
            binding.user_id = user["id"]
        name = user.get("display_name") or user.get("username")
        joined = member_role(session, row.space_id, user["id"]) is not None
    message = f"已关联为 {name}，回到聊天里直接发消息即可。"
    if not joined:
        message = f"已关联为 {name}。不过你还不是这个团队空间的成员，请先请管理员把你加进去。"
    return {"user_id": user["id"], "message": message}


# ---------------------------------------------------------------------------
# lab 测试渠道：用 HTTP 塞入站消息、读发出去的消息，验收用例驱动整条链路
# ---------------------------------------------------------------------------

#: installation_id -> 发出去的消息（进程内存，只给 lab 用）
TEST_OUTBOX: dict[str, list[dict[str, Any]]] = {}
_OUTBOX_LOCK = threading.Lock()


class TestChannel:
    __test__ = False  # 不是 pytest 用例类

    def __init__(self, info: ce.InstallationInfo, _handler: Any) -> None:
        self.info = info

    def connect(self, stop: threading.Event, ready: Any) -> None:
        ready()
        stop.wait()

    def send(self, out: ce.OutboundMessage) -> str:
        message_id = new_id("tmsg")
        with _OUTBOX_LOCK:
            TEST_OUTBOX.setdefault(self.info.id, []).append({"id": message_id, **out.__dict__})
        return message_id


def _test_installation(ctx: TeamContext, inst_id: str, secret: str | None) -> None:
    with ctx.session() as session:
        inst = session.get(tm.TeamChannelInstallation, inst_id)
        if inst is None or inst.channel_type != "test" or (inst.secrets_json or {}).get("secret") != secret:
            raise TeamNotFound("test channel not found", "team_channel_not_found")


def _media(items: Any) -> list[ce.Media]:
    out = []
    for item in items or []:
        try:
            data = base64.b64decode(str(item.get("data_b64") or ""), validate=True)
        except (binascii.Error, ValueError) as error:
            raise TeamError("media data_b64 is not base64", "team_invalid") from error
        out.append(ce.Media(filename=str(item.get("filename") or "file"),
                            content_type=str(item.get("content_type") or "application/octet-stream"), data=data))
    return out


# ---------------------------------------------------------------------------
# 数字员工工具：查看、接入、断开聊天渠道（权限同界面：能管这个员工的人；数字员工按它所有者）
# ---------------------------------------------------------------------------


def _register_tools(ctx: TeamContext, supervisor: ce.Supervisor) -> None:

    from awb_cp.team.tools import _EMPLOYEE_REF, _checked, _employee, _owner_role, _p

    def tool(name: str, description: str, props: dict[str, Any], required: tuple[str, ...]) -> Any:
        schema = {"type": "object", "properties": props, "additionalProperties": False, "required": list(required)}
        return lambda fn: ctx.tools.register(name, category="employee", description=description,
                                             input_schema=schema)(_checked(schema, fn))

    def actor(session: Session, ident: Any) -> str:
        user_id, role = _owner_role(session, ident)
        if not user_id or role is None:
            raise TeamForbidden("the acting person (or this employee's owner) is not a member of the team space",
                                "team_channel_manage_forbidden")
        return user_id

    @tool("employee_channel_list", "Chat-app connections of a digital employee (people talk to it from that chat "
          "app), plus the channel types the administrator has turned on and the config fields each one needs. "
          "In DingTalk, Weaver, and Feishu, connected members can send /help to the bot to see its commands.",
          {"employee_id": _EMPLOYEE_REF}, ("employee_id",))
    def employee_channel_list(session: Session, _ctx: TeamContext, ident: Any, args: dict[str, Any]) -> Any:
        emp = _employee(session, ident, args["employee_id"])
        viewer = actor(session, ident)
        rows = session.scalars(select(tm.TeamChannelInstallation).where(
            tm.TeamChannelInstallation.employee_id == emp.user_id,
            tm.TeamChannelInstallation.channel_type.in_(list(ce.active_types(ctx))),
            tm.TeamChannelInstallation.status == "active").order_by(tm.TeamChannelInstallation.created_at))
        enabled = ctx.service.channel_enabled_types()
        return {"channels": [_view(session, row, viewer, supervisor) for row in rows],
                "available_types": [{"type": t, "fields": [{"key": f.key, "secret": f.secret} for f in ce.SPECS[t].fields],
                                     "callback_url": _callback_url(ctx, t)} for t in CHANNEL_PLATFORMS if t in enabled]}

    @tool("employee_channel_connect", "Connect a digital employee to a chat app with a bot's credentials (fields from "
          "employee_channel_list available_types); secret fields are stored and never returned. Only for the "
          "employee's owner or a team-space owner / admin.", {
              "employee_id": _EMPLOYEE_REF,
              "channel_type": _p("string", "A type from available_types"),
              "config": _p("object", "{field key: value} for that type"),
          }, ("employee_id", "channel_type", "config"))
    def employee_channel_connect(session: Session, _ctx: TeamContext, ident: Any, args: dict[str, Any]) -> Any:
        emp = _employee(session, ident, args["employee_id"])
        inst = connect(session, ctx, emp, actor(session, ident), args["channel_type"], args["config"])
        view = _view(session, inst, actor(session, ident), supervisor)
        return view

    @tool("employee_channel_disconnect", "Disconnect one chat-app connection of a digital employee (id from "
          "employee_channel_list). Same permission as employee_channel_connect.",
          {"channel_id": _p("string", "Connection id")}, ("channel_id",))
    def employee_channel_disconnect(session: Session, _ctx: TeamContext, ident: Any, args: dict[str, Any]) -> Any:
        user_id = actor(session, ident)
        inst = session.get(tm.TeamChannelInstallation, args["channel_id"])
        if inst is None or inst.status != "active" or inst.space_id != ident.space_id:
            raise TeamNotFound("channel connection not found", "team_channel_not_found")
        employee = session.get(tm.TeamEmployee, inst.employee_id)
        if employee is None or not can_manage_employee(session, employee, user_id):
            raise TeamForbidden("only the employee owner or a team space owner / admin can disconnect it",
                                "team_channel_manage_forbidden")
        inst.status, inst.revoked_at, inst.updated_at = "revoked", iso(), iso()
        _publish_changed(session, inst, user_id)
        return {"disconnected": inst.id}


# ---------------------------------------------------------------------------
# 路由
# ---------------------------------------------------------------------------


def register(router: APIRouter, ctx: TeamContext) -> None:
    current_user = user_dependency(ctx)
    test_enabled = ce.test_channel_enabled()

    @router.get("/v1/channels/config")
    def channel_config(user: dict = Depends(current_user)) -> Any:
        enabled = ctx.service.channel_enabled_types()
        types = [t for t in CHANNEL_PLATFORMS if t in enabled]  # test 渠道不进界面
        return ok({"enabled": bool(types), "types": [
            {"type": t, "fields": [{"key": f.key, "secret": f.secret, "min_len": f.min_len} for f in ce.SPECS[t].fields],
             "callback_url": _callback_url(ctx, t)} for t in types]})

    supervisor = ce.Supervisor(ctx)
    engine = ce.Router(ctx, supervisor)
    supervisor.handler = engine.handle
    ctx.services["channels"] = engine
    ctx.services["channel_supervisor"] = supervisor
    ctx.bus.on("run.status_changed", engine.on_run_status_changed)
    ctx.bus.on("issue.deleted", lambda session, issue, **_: session.execute(delete(tm.TeamChannelIssueOrigin).where(
        tm.TeamChannelIssueOrigin.issue_id == issue.id)))
    ctx.bus.on("space.deleted", lambda session, **_: wake_job(session, "channel-supervisor"))
    ctx.jobs.add_deadline("channel-supervisor", supervisor.reconcile)
    ctx.jobs.add_deadline("channel-thread-archive", engine.archive_idle_threads, threaded=True)
    channel_weaver.register(router, ctx, engine)
    if test_enabled:
        ce.FACTORIES["test"] = TestChannel
    else:
        ce.FACTORIES.pop("test", None)
    _register_tools(ctx, supervisor)

    @router.get("/v1/employees/{employee_id}/channels")
    def employee_channels(employee_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            employee = _employee(session, employee_id, user["id"])
            rows = session.scalars(select(tm.TeamChannelInstallation).where(
                tm.TeamChannelInstallation.employee_id == employee.user_id,
                tm.TeamChannelInstallation.channel_type.in_(list(ce.active_types(ctx))),
                tm.TeamChannelInstallation.status == "active").order_by(tm.TeamChannelInstallation.created_at))
            return ok([_view(session, row, user["id"], supervisor) for row in rows])

    @router.post("/v1/employees/{employee_id}/channels")
    def connect_channel(employee_id: str, body: dict[str, Any] = Body(default_factory=dict),
                        user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            employee = _employee(session, employee_id, user["id"])
            inst = connect(session, ctx, employee, user["id"], str(body.get("channel_type") or ""),
                           body.get("config"))
            view = _view(session, inst, user["id"], supervisor)
        return ok(view)

    @router.get("/v1/spaces/{space_id}/channels")
    def space_channels(space_id: str, channel_type: str = Query(default=""), user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            require_member(session, space_id, user["id"])
            query = select(tm.TeamChannelInstallation).where(
                tm.TeamChannelInstallation.space_id == space_id, tm.TeamChannelInstallation.status == "active",
                tm.TeamChannelInstallation.channel_type.in_(list(ce.active_types(ctx))))
            if channel_type:
                query = query.where(tm.TeamChannelInstallation.channel_type == channel_type)
            out = []
            for row in session.scalars(query.order_by(tm.TeamChannelInstallation.created_at)):
                employee = session.get(tm.TeamEmployee, row.employee_id)
                if employee is not None and can_view_employee(session, employee, user["id"]):
                    out.append(_view(session, row, user["id"], supervisor))
            return ok(out)

    @router.delete("/v1/channels/{installation_id}")
    def disconnect_channel(installation_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            inst = session.get(tm.TeamChannelInstallation, installation_id)
            if inst is None or inst.status != "active" or member_role(session, inst.space_id, user["id"]) is None:
                raise TeamNotFound("channel connection not found", "team_channel_not_found")
            employee = session.get(tm.TeamEmployee, inst.employee_id)
            if employee is None or not can_manage_employee(session, employee, user["id"]):
                raise TeamForbidden("only the employee owner or a team space owner / admin can disconnect it",
                                    "team_channel_manage_forbidden")
            inst.status, inst.revoked_at, inst.updated_at = "revoked", iso(), iso()
            _publish_changed(session, inst, user["id"])
        return ok({"disconnected": installation_id})

    # ---------------- 钉钉群（Multica 近期钉群：员工详情和设置里看，团队空间 owner / admin 能「忘记」） ----------------

    def _visible_installation(session: Session, installation_id: str, user_id: str) -> tm.TeamChannelInstallation:
        inst = session.get(tm.TeamChannelInstallation, installation_id)
        employee = session.get(tm.TeamEmployee, inst.employee_id) if inst is not None else None
        if inst is None or inst.status != "active" or employee is None or \
                member_role(session, inst.space_id, user_id) is None or not can_view_employee(session, employee, user_id):
            raise TeamNotFound("channel connection not found", "team_channel_not_found")
        return inst

    @router.get("/v1/channels/{installation_id}/groups")
    def channel_groups(installation_id: str, activity: str = Query(default=""), limit: int = Query(default=0),
                       offset: int = Query(default=0), user: dict = Depends(current_user)) -> Any:
        if activity not in ("", "inactive"):
            raise TeamError("activity must be inactive when provided", "team_invalid")
        inactive = activity == "inactive"
        page = limit or channel_dingtalk.INACTIVE_PAGE_SIZE
        if inactive and not 1 <= page <= channel_dingtalk.INACTIVE_MAX_PAGE:
            raise TeamError("limit must be between 1 and 100", "team_invalid")
        if offset < 0:
            raise TeamError("offset must be a non-negative integer", "team_invalid")
        with ctx.session() as session:
            _visible_installation(session, installation_id, user["id"])
            since = iso_after(-channel_dingtalk.ACTIVE_GROUP_DAYS * 86400)
            return ok(channel_dingtalk.list_groups(session, installation_id, since, inactive=inactive, limit=page,
                                                   offset=offset))

    @router.delete("/v1/channels/{installation_id}/groups/{conversation_id}")
    def forget_channel_group(installation_id: str, conversation_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            inst = _visible_installation(session, installation_id, user["id"])
            if member_role(session, inst.space_id, user["id"]) not in ("owner", "admin"):
                raise TeamForbidden("only a team space owner / admin can forget a group", "team_channel_manage_forbidden")
            row = session.get(tm.TeamChannelGroupPresence, (installation_id, conversation_id))
            if row is None:
                raise TeamNotFound("group not found", "team_channel_group_not_found")
            session.delete(row)
            _publish_changed(session, inst, user["id"])
        return ok({"forgotten": conversation_id})

    # ---------------- 绑定页（成员从聊天里点开，不带 Beatrice 登录态） ----------------

    @router.get("/channel-bind", response_class=HTMLResponse)
    def bind_page(token: str = Query(default="")) -> Any:
        return HTMLResponse(_BIND_PAGE.replace("__TOKEN__", json.dumps(token).replace("<", "\\u003c")))

    @router.post("/channel-bind")
    def bind(body: dict[str, Any] = Body(default_factory=dict)) -> Any:
        return ok(redeem_binding(ctx, str(body.get("token") or ""), str(body.get("username") or ""),
                                 str(body.get("password") or "")))

    # ---------------- lab 测试渠道 ----------------

    if not test_enabled:
        return

    @router.post("/hooks/channel-test/{installation_id}/inbound")
    def test_inbound(installation_id: str, body: dict[str, Any] = Body(default_factory=dict),
                     x_channel_test_secret: str | None = Header(default=None)) -> Any:
        _test_installation(ctx, installation_id, x_channel_test_secret)
        msg = ce.InboundMessage(
            installation_id=installation_id, message_id=str(body.get("message_id") or ""),
            chat_id=str(body.get("chat_id") or ""), chat_type=str(body.get("chat_type") or ce.P2P),
            sender_id=str(body.get("sender_id") or ""), text=str(body.get("text") or ""),
            sender_name=str(body.get("sender_name") or ""), thread_id=str(body.get("thread_id") or ""),
            addressed_to_bot=bool(body.get("addressed_to_bot")), media=_media(body.get("media")))
        if not msg.chat_id or not msg.sender_id or msg.chat_type not in (ce.P2P, ce.GROUP):
            raise TeamError("chat_id, sender_id and chat_type (p2p / group) are required", "team_invalid")
        return ok(engine.handle(msg).view())

    @router.get("/hooks/channel-test/{installation_id}/outbox")
    def test_outbox(installation_id: str, x_channel_test_secret: str | None = Header(default=None)) -> Any:
        _test_installation(ctx, installation_id, x_channel_test_secret)
        with _OUTBOX_LOCK:
            return ok(list(TEST_OUTBOX.get(installation_id, [])))
