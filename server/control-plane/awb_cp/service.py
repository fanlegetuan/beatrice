from __future__ import annotations

import logging
import os
import re
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from awb_cp import ldap_auth
from awb_cp.control_store import (
    AuthenticationError,
    ConflictError,
    ControlStoreError,
    ControlStore,
    NotFoundError,
    SessionRevokedError,
    UserDisabledError,
    hash_secret,
    iso_utc,
    new_opaque_token,
)
from awb_common.config import Settings
from awb_common.engine import DEFAULT_ENGINE, VALID_ENGINES
from awb_common.node_tokens import NodeTokenError, NodeTokenSigner

log = logging.getLogger("awb.cp.service")

ROLE_CONTROL_PLANE = "control-plane"
ROLE_EXECUTION_NODE = "execution-node"
VALID_ROLES = frozenset({ROLE_CONTROL_PLANE, ROLE_EXECUTION_NODE})
VALID_NODE_STATUSES = frozenset({"offline", "online", "disabled"})

#: 跨节点扇出最多同时打几台：一台慢不拖住后面的，整轮上限接近单次超时而不是 N 倍。
NODE_FANOUT_WORKERS = 8


def call_nodes(node_ids: Sequence[str], call: Callable[[str], Any], *,
               max_workers: int = NODE_FANOUT_WORKERS) -> list[tuple[Any, Exception | None]]:
    """并发调多台节点，按输入顺序返回 ``(结果, 异常)``；单台失败 / 超时不影响别的。"""
    if not node_ids:
        return []

    def one(node_id: str) -> tuple[Any, Exception | None]:
        try:
            return call(node_id), None
        except Exception as error:  # noqa: BLE001 - 交给调用方按原来的口径分类
            return None, error

    with ThreadPoolExecutor(max_workers=min(max_workers, len(node_ids))) as pool:
        return list(pool.map(one, node_ids))

#: 管理端字段名 → model_overrides 表列名。表里显示名分两列：探测上报的和管理员覆盖的。
#: ``manual`` 是「手工添加模型」标记；``efforts`` 是管理员自定义档位，空 = 不自定义。
#: 用户名同时是节点上的目录名：只收 ASCII 字母数字和 ``._-``，64 个以内（只管新建，已有账号不动）
USERNAME_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
#: 和对应列的 VARCHAR 长度一致
DISPLAY_NAME_MAX = 256
NODE_NAME_MAX = 128
PUBLIC_URL_MAX = 2048
MODEL_DISPLAY_NAME_MAX = 128
MODEL_GROUP_NAME_MAX = 128
MODEL_GROUP_DESCRIPTION_MAX = 512

MODEL_FIELD_COLUMNS = {
    "display_name": "display_name_override",
    "context_window": "context_window",
    "oneshot": "is_oneshot",
    "manual": "is_manual",
    "efforts": "custom_efforts",
}

#: 覆盖/分组都按引擎存，缺省引擎跟着全局目录口径走。
DEFAULT_MODEL_ENGINE = DEFAULT_ENGINE


def _group_description(value: Any) -> str | None:
    text = str(value).strip() if value else ""
    if len(text) > MODEL_GROUP_DESCRIPTION_MAX:
        raise ControlPlaneError(f"description must be {MODEL_GROUP_DESCRIPTION_MAX} characters or fewer")
    return text or None


def _upgrade_stored_runtime_settings(settings: dict[str, Any]) -> dict[str, Any]:
    """把存量 runtime.config 的 settings 改成现行格式。

    - 会话策略键：旧的 ``ccmgr_session_idle_ms`` 改名为 ``sessions_idle_ms``（新键已存在
      时以新键为准）；条数上限、回收间隔两项策略已删，键直接丢弃。一个空闲键都没有时
      补默认值，否则管理端显示为空、校验也过不去。
    - ``model_groups`` 旧格式 ``{gid: [model_id]}`` 补成按引擎分的结构。
    """
    from awb_common.admin.platform_settings import (
        SESSIONS_IDLE_MS_DEFAULT,
        upgrade_legacy_model_groups,
    )

    legacy = {
        "ccmgr_session_idle_ms": "sessions_idle_ms",
    }
    retired = (
        "ccmgr_max_live_sessions",
        "sessions_max_live",
        "ccmgr_idle_reap_interval_ms",
        "sessions_reap_interval_ms",
    )
    out = dict(settings)
    out.setdefault("token_quota_day_start", "09:00")
    out.setdefault("token_quota_timezone", "Asia/Shanghai")
    for key in retired:
        out.pop(key, None)
    for old, new in legacy.items():
        if old in out:
            value = out.pop(old)
            out.setdefault(new, value)
    if out.get("sessions_idle_ms") is None:
        out["sessions_idle_ms"] = SESSIONS_IDLE_MS_DEFAULT
    if isinstance(out.get("model_groups"), dict):
        out["model_groups"] = upgrade_legacy_model_groups(out["model_groups"])
    return out


def _custom_efforts(raw: Any, engine: str) -> list[str] | None:
    """管理员自定义档位：该引擎合法档的有序子集；空列表 / null = 不自定义。"""
    from awb_common.engine.models import effort_ids_for_engine

    if raw is None:
        return None
    if not isinstance(raw, list) or not all(isinstance(item, str) for item in raw):
        raise ControlPlaneError("efforts must be a list of effort ids")
    allowed = effort_ids_for_engine(engine)
    picked = {item.strip() for item in raw}
    unknown = picked - set(allowed)
    if unknown:
        raise ControlPlaneError(f"unsupported efforts for {engine}: " + ", ".join(sorted(unknown)))
    # 按引擎档位顺序存，桌面端选择器从低到高排。
    return [eid for eid in allowed if eid in picked] or None


def _model_engine(params: dict[str, Any]) -> str:
    """从管理端参数里取引擎；必填。

    缺了或不认识都直接报错，不静默落回 claude —— 那会让管理端漏传 / 拼错引擎名时把
    Codex 的配置写进 Claude，页面上还显示保存成功。
    """
    raw = params.get("engine")
    if raw is None or str(raw).strip() == "":
        raise ControlPlaneError("engine is required")
    engine = str(raw).strip().lower()
    if engine not in VALID_ENGINES:
        raise ControlPlaneError(f"unknown engine: {raw}")
    return engine


def _group_models_param(params: dict[str, Any]) -> dict[str, list[str]] | None:
    """取分组绑定的入参；没传返回 None（= 不动绑定）。

    新形状 ``models``：``{engine: [model_id]}``。也吃旧的 ``model_ids: [model_id]``
    （engine 维度上线前 admin-ui / 运维脚本发的），一律当 claude。
    """
    if params.get("models") is not None:
        return dict(params["models"] or {})
    if params.get("model_ids") is not None:
        return {DEFAULT_MODEL_ENGINE: list(params["model_ids"] or [])}
    return None


def operator_identifier(params: dict[str, Any]) -> str:
    """管理端指账号的三种写法：user_id / id / name（后者是用户名）。"""
    return str(params.get("user_id") or params.get("id") or params.get("name") or "")


#: 管理端能开关的聊天平台（ADR-0043）和开关存在 platform_settings 里的键
CHANNEL_PLATFORMS = ("dingtalk", "weaver", "feishu")
CHANNEL_SETTINGS_KEY = "team.channels"
#: 泛微 E10 桥接插件长轮询用的令牌（平台只有一个插件；照 GitLab 令牌的口径存库、不回原文）
CHANNEL_WEAVER_BRIDGE_KEY = "team.channels.weaver_bridge"
WEAVER_BRIDGE_TOKEN_MIN = 16


class ControlPlaneError(RuntimeError):
    code = "control_plane_error"


class ValidationError(ControlPlaneError):
    code = "validation_error"


class ImmutableUsernameError(ControlPlaneError):
    code = "username_immutable"


class LoginError(ControlPlaneError):
    code = "login_failed"


class AccountNotProvisionedError(LoginError):
    code = "account_not_provisioned"


class LdapUnavailableError(ControlPlaneError):
    code = "ldap_unavailable"


class LdapBoundError(ControlPlaneError):
    code = "ldap_bound"


@dataclass
class ControlPlaneService:
    store: ControlStore
    signer: NodeTokenSigner
    settings: Settings
    node_access_ttl_seconds: int = 15 * 60
    node_admin_ttl_seconds: int = 5 * 60
    #: 账号跨节点迁移的节点通信实现，由 app 层注入（见 awb_cp.operator_migration）。
    #: 编排逻辑只认这个协议，测试传假的即可覆盖阶段机而不用起节点。
    migration_transport: Any | None = None
    #: 把一个用户的投影立刻推给节点（``user_projection_upsert``），由 app 层注入。
    #: 会话代数推进后靠它让节点当场知道，不等下一次心跳。
    push_projection: Callable[[str, dict[str, Any]], Any] | None = None
    notify_user_revoked: Callable[[str], None] | None = None

    def ping(self) -> bool:
        return self.store.ping()

    def create_node(self, *, name: str, public_url: str) -> dict[str, Any]:
        node, credential = self.store.create_node(
            name=self._required(name, "name", NODE_NAME_MAX),
            public_url=self._url(public_url),
        )
        return {"node": node, "credential": credential, "warnings": self._node_warnings(node)}

    def bootstrap_node(
        self,
        *,
        node_id: str,
        name: str,
        public_url: str,
        credential: str,
    ) -> dict[str, Any]:
        """Idempotently pre-register a development node with an explicit secret."""
        clean_id = self._required(node_id, "node_id")
        clean_name = self._required(name, "name")
        clean_credential = self._required(credential, "credential")
        existing_by_id = self.store.get_node(clean_id)
        existing_by_name = next(
            (node for node in self.store.list_nodes() if node["name"] == clean_name), None
        )
        if existing_by_id is not None or existing_by_name is not None:
            if (
                existing_by_id is None
                or existing_by_name is None
                or existing_by_id["id"] != existing_by_name["id"]
            ):
                raise ConflictError(f"bootstrap node id/name mismatch: {clean_id}/{clean_name}")
            if not self.store.authenticate_node_credential(clean_id, clean_credential):
                raise ConflictError(f"bootstrap credential mismatch for node: {clean_id}")
            return {
                "node": existing_by_id,
                "created": False,
                "warnings": self._node_warnings(existing_by_id),
            }
        node, _ = self.store.create_node(
            node_id=clean_id,
            name=clean_name,
            public_url=self._url(public_url),
            credential=clean_credential,
        )
        return {"node": node, "created": True, "warnings": self._node_warnings(node)}

    def list_nodes(self) -> list[dict[str, Any]]:
        return self.store.list_nodes()

    def get_node(self, node_id: str) -> dict[str, Any]:
        node = self.store.get_node(node_id)
        if node is None:
            raise NotFoundError(f"node not found: {node_id}")
        return node

    def update_node(
        self,
        node_id: str,
        *,
        name: str | None = None,
        public_url: str | None = None,
        status: str | None = None,
    ) -> dict[str, Any]:
        changes: dict[str, Any] = {}
        if name is not None:
            changes["name"] = self._required(name, "name", NODE_NAME_MAX)
        if public_url is not None:
            changes["public_url"] = self._url(public_url)
        if status is not None:
            if status not in VALID_NODE_STATUSES:
                raise ValidationError(f"invalid node status: {status}")
            changes["status"] = status
        node = self.store.update_node(node_id, **changes)
        return {"node": node, "warnings": self._node_warnings(node)}

    def delete_node(self, node_id: str) -> dict[str, Any]:
        self.store.delete_node(node_id)
        return {"deleted": True}

    def register_node(
        self,
        *,
        node_id: str,
        credential: str,
        name: str | None = None,
        public_url: str | None = None,
        management_url: str | None = None,
        server_version: str | None = None,
        metadata: dict[str, Any] | None = None,
        source_ip: str | None = None,
    ) -> dict[str, Any]:
        """只接纳安装任务登记过的节点，已上线节点凭证保持有效。"""
        clean_id = self._node_id(node_id)
        existing = self.store.get_node(clean_id)
        if existing is not None and self.store.authenticate_node_credential(clean_id, credential):
            changes: dict[str, Any] = {}
            if public_url is not None:
                changes["public_url"] = self._url(public_url)
            if server_version is not None:
                changes["server_version"] = self._required(server_version, "server_version")
            if metadata is not None:
                changes["metadata"] = metadata
            node = self.store.register_node(clean_id, **changes)
            admin_token, expires_at = self.signer.issue_admin_token(
                node_id=clean_id, ttl_seconds=self.node_admin_ttl_seconds
            )
            return {
                "node": node,
                "node_admin_token": admin_token,
                "node_admin_token_expires_at": self._timestamp(expires_at),
                "warnings": self._node_warnings(node),
                "control_signing_public_key": self.signer.public_key_pem,
                "user_projections": self.store.list_user_projections(clean_id),
                "engine_update": self._engine_update_for_node(clean_id),
            }
        log.warning("node admission refused node_id=%s source_ip=%s", clean_id, source_ip or "unknown")
        raise AuthenticationError("节点未通过部署向导接入，或凭证不匹配；请在管理端添加或接管节点")

    def _engine_update_for_node(self, node_id: str) -> dict[str, Any]:
        """节点只会收到轮到自己的目标版本；``scope`` 缺省表示该引擎对所有节点生效。"""
        state = dict(self.store.get_platform_setting("engine.update") or {})
        scope = state.pop("scope", None) or {}
        targets = state.get("targets") or {}
        state["targets"] = {engine: version for engine, version in targets.items() if node_id in scope.get(engine, [node_id])}
        return state

    def heartbeat_node(
        self,
        *,
        node_id: str,
        credential: str,
        server_version: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        self._require_node_credential(node_id, credential)
        changes: dict[str, Any] = {}
        if server_version is not None:
            changes["server_version"] = self._required(server_version, "server_version")
        if metadata is not None:
            changes["metadata"] = metadata
        node = self.store.heartbeat_node(node_id, **changes)
        return {
            "node": node,
            "warnings": self._node_warnings(node),
            "user_projections": self.store.list_user_projections(node_id),
            "engine_update": self._engine_update_for_node(node_id),
        }

    def create_user(
        self,
        *,
        username: str,
        password: str | None = None,
        display_name: str | None = None,
        node_id: str | None = None,
        active: bool = True,
        ldap_username: str | None = None,
        verify_ldap: bool = True,
    ) -> dict[str, Any]:
        initial_password = password or new_opaque_token("")[:16]
        if ldap_username:
            ldap_username = ldap_username.strip().lower()
            if verify_ldap and ldap_username not in self._ldap_entries([ldap_username]):
                raise NotFoundError(f"domain account not found: {ldap_username}")
        user = self.store.create_user(
            username=self._username(username),
            password=self._password(initial_password),
            display_name=self._required(display_name, "display_name", DISPLAY_NAME_MAX)
            if display_name and display_name.strip() else None,
            active=active,
            ldap_username=ldap_username or None,
        )
        warnings: list[str] = []
        assignment = None
        if node_id is not None:
            assigned = self.assign_user(user["id"], node_id)
            assignment = assigned["assignment"]
            warnings = assigned["warnings"]
        return {
            "user": user,
            "assignment": assignment,
            "warnings": warnings,
            "initial_password": initial_password,
        }

    def update_user(
        self,
        user_id: str,
        *,
        username: str | None = None,
        display_name: str | None = None,
        password: str | None = None,
        active: bool | None = None,
        node_id: str | None = None,
        from_directory: bool = False,
    ) -> dict[str, Any]:
        if node_id is not None:
            # 先挡再改：别让同一请求里的改名、改密先落库，归属却被拒。
            self.refuse_while_migrating(user_id)
        changes: dict[str, Any] = {}
        if username is not None:
            current = self.store.get_user(user_id)
            if current is None:
                raise NotFoundError(f"user not found: {user_id}")
            requested_username = self._required(username, "username")
            if requested_username != current["username"]:
                raise ImmutableUsernameError("username cannot be changed")
        if display_name is not None:
            changes["display_name"] = self._required(display_name, "display_name", DISPLAY_NAME_MAX)
            if not from_directory:
                self.refuse_display_name_if_ldap_bound(user_id, changes["display_name"])
        if password is not None:
            self.refuse_if_ldap_bound(user_id)
            changes["password"] = self._password(password)
        if active is not None:
            changes["active"] = active
        user = self.store.update_user(user_id, **changes)
        # 改密码 / 停用的 session_epoch 递增在 store 里一起做（见 update_user），
        # 这里只把生效范围回报给管理端。
        epoch_bumped = password is not None or active is False
        if epoch_bumped:
            user = self.store.get_user(user_id) or user
            self._push_revocation(user_id)
        assignment = self.store.get_user_assignment(user_id)
        warnings: list[str] = []
        if node_id is not None:
            assigned = self.assign_user(user_id, node_id)
            assignment = assigned["assignment"]
            warnings = assigned["warnings"]
        elif assignment:
            node = self.store.get_node(assignment["node_id"])
            warnings = self._node_warnings(node) if node else ["assigned_node_missing"]
        return {
            "user": user,
            "assignment": assignment,
            "warnings": warnings,
            "sessions_revoked": epoch_bumped,
        }

    def refuse_if_ldap_bound(self, user_id: str) -> None:
        """绑了域账号、LDAP 又开着：密码归 AD 管，本地改了也登不进来。"""
        user = self.store.get_user(user_id)
        if user and user.get("ldap_username") and self.ldap_config()["enabled"]:
            raise LdapBoundError("这个账号用域账号密码登录，密码请在 AD 里改")

    def refuse_display_name_if_ldap_bound(self, user_id: str, display_name: str) -> None:
        """显示名归 AD 管：本地改了，下一次 LDAP 同步又会改回去。原样提交（管理端整表单保存）不算改。"""
        user = self.store.get_user(user_id)
        if (
            user
            and display_name != user.get("display_name")
            and ldap_auth.directory_manages_display_name(user.get("ldap_username"), self.ldap_config())
        ):
            raise LdapBoundError("这个账号的显示名从 AD 同步，请在 AD 里改")

    def refuse_while_migrating(self, user_id: str) -> None:
        """账号迁移进行中，改归属 / 删号会和迁移的翻归属、回滚互相打架，一律拒绝。"""
        if self.store.active_migration_for_user(user_id):
            raise ConflictError("账号正在迁移，等迁移结束再操作")

    def assign_user(self, user_id: str, node_id: str) -> dict[str, Any]:
        if self.store.get_user(user_id) is None:
            raise NotFoundError(f"user not found: {user_id}")
        self.refuse_while_migrating(user_id)
        node = self.store.get_node(node_id)
        if node is None:
            raise NotFoundError(f"node not found: {node_id}")
        if getattr(self, "node_assignment_blocked", lambda _: False)(node_id):
            raise ValidationError("节点部署或引擎配置尚未完成，请先在部署向导完成检查")
        assignment = self.store.assign_user(user_id, node_id)
        return {"assignment": assignment, "warnings": self._node_warnings(node)}

    def password_login(self, *, username: str, password: str) -> dict[str, Any]:
        """登录。LDAP 开着时，绑了域账号的人只认域密码，没绑的照旧用本地密码。

        用户名可以填 Beatrice 账号名，也可以填绑定的域账号名。
        """
        name = username.strip()
        cfg = self.ldap_config()
        if cfg["enabled"]:
            # 先认 Beatrice 账号名：另一个账号绑的域账号恰好和某个本地账号同名时，不能把本地那个人挤掉
            user = self.store.get_user_by_username(name) or self.store.get_user_by_ldap_username(name.lower())
            if user is not None and user.get("ldap_username"):
                if user.get("kind") != "human" or not user.get("active"):
                    raise LoginError("invalid username or password")
                if self._ldap_call(ldap_auth.authenticate, cfg, user["ldap_username"], password) is None:
                    raise LoginError("invalid username or password")
                self.store.mark_user_login(user["id"])
                return self._issue_session(user)
        user = self.store.authenticate_user(name, password)
        if user is None:
            # 本地对不上、但域里有这个人且密码对：说清楚是没开号，不是密码错。先验过密码，
            # 不会被拿来探测域里有谁。
            if cfg["enabled"] and self.store.get_user_by_username(name) is None:
                if self._ldap_call(ldap_auth.authenticate, cfg, name, password) is not None:
                    raise AccountNotProvisionedError("account not provisioned, ask the administrator to open it")
            raise LoginError("invalid username or password")
        self.store.mark_user_login(user["id"])
        return self._issue_session(user)

    # ---- LDAP -----------------------------------------------------------

    def ldap_config(self) -> dict[str, Any]:
        saved = self.store.get_platform_setting(ldap_auth.SETTINGS_KEY)
        return ldap_auth.normalize(saved) if isinstance(saved, dict) else dict(ldap_auth.DEFAULTS)

    @staticmethod
    def _ldap_call(fn: Callable[..., Any], *args: Any) -> Any:
        try:
            return fn(*args)
        except ldap_auth.LdapUnavailable as exc:
            raise LdapUnavailableError(str(exc)) from exc

    # ---- 聊天工具渠道（ADR-0043）------------------------------------------

    def channel_enabled_types(self) -> set[str]:
        """管理端打开了的聊天平台。没存过 = 全关。"""
        saved = self.store.get_platform_setting(CHANNEL_SETTINGS_KEY)
        saved = saved if isinstance(saved, dict) else {}
        return {t for t in CHANNEL_PLATFORMS if saved.get(t) is True}

    def channel_settings_view(self) -> dict[str, Any]:
        enabled = self.channel_enabled_types()
        bridge = self._secret_view(self.weaver_bridge_token())
        return {**{t: t in enabled for t in CHANNEL_PLATFORMS}, "public_base_url_configured": bool(self.public_base_url()),
                "weaver_bridge_token_configured": bridge["configured"],
                "weaver_bridge_token_fingerprint": bridge["fingerprint"]}

    def weaver_bridge_token(self) -> str:
        saved = self.store.get_platform_setting(CHANNEL_WEAVER_BRIDGE_KEY)
        return str(saved.get("token") or "") if isinstance(saved, dict) else ""

    def public_base_url(self) -> str:
        """管理端「对外访问地址」（首次启动取 AWB_PUBLIC_BASE_URL）。"""
        return str(self.runtime_settings()["settings"].get("public_base_url") or "").rstrip("/")

    def set_channel_settings(self, params: dict[str, Any]) -> dict[str, Any]:
        """``{dingtalk: bool, weaver: bool, feishu: bool, weaver_bridge_token?: str}``，没给的沿用原来的；令牌给空串 = 清除。

        成员关联账号的链接用对外访问地址，没填不能打开任何平台；泛微还要先有桥接令牌（E10 里的桥接插件拿它来取活）。
        """
        token = params.get("weaver_bridge_token")
        if token is not None:
            if not isinstance(token, str):
                raise ControlPlaneError("weaver_bridge_token must be a string")
            token = token.strip()
            if token and len(token) < WEAVER_BRIDGE_TOKEN_MIN:  # 空串 = 清除
                raise ControlPlaneError(f"weaver_bridge_token must be at least {WEAVER_BRIDGE_TOKEN_MIN} characters")
        enabled = self.channel_enabled_types()
        for t in CHANNEL_PLATFORMS:
            if t not in params:
                continue
            if not isinstance(params[t], bool):
                raise ControlPlaneError(f"{t} must be true or false")
            (enabled.add if params[t] else enabled.discard)(t)
        if enabled and not self.public_base_url():
            raise ControlPlaneError("fill in the public base URL first: members open it to link their chat accounts")
        if "weaver" in enabled and not (token if token is not None else self.weaver_bridge_token()):
            raise ControlPlaneError("set the Weaver bridge token first: the E10 bridge plugin uses it to fetch messages")
        if token is not None:
            self.store.set_platform_setting(CHANNEL_WEAVER_BRIDGE_KEY, {"token": token}, updated_by="admin")
        self.store.set_platform_setting(CHANNEL_SETTINGS_KEY, {t: t in enabled for t in CHANNEL_PLATFORMS},
                                        updated_by="admin")
        return self.channel_settings_view()

    def ldap_settings_view(self) -> dict[str, Any]:
        cfg = self.ldap_config()
        secret = self._secret_view(cfg.pop("bind_password"))
        return {**cfg, "bind_password_configured": secret["configured"], "tls_modes": list(ldap_auth.TLS_MODES)}

    def _ldap_merged(self, params: dict[str, Any]) -> dict[str, Any]:
        """设置页提交的值叠在已存的上面；没填绑定密码 = 沿用原来的。"""
        current = self.ldap_config()
        patch = {k: v for k, v in params.items() if k in ldap_auth.DEFAULTS}
        if not patch.get("bind_password"):
            patch.pop("bind_password", None)
        try:
            return ldap_auth.normalize({**current, **patch})
        except (TypeError, ValueError) as exc:
            raise ControlPlaneError(str(exc)) from exc

    def set_ldap_settings(self, params: dict[str, Any]) -> dict[str, Any]:
        cfg = self._ldap_merged(params)
        self.store.set_platform_setting(ldap_auth.SETTINGS_KEY, cfg, updated_by="admin")
        return self.ldap_settings_view()

    def test_ldap_settings(self, params: dict[str, Any]) -> dict[str, Any]:
        """用设置页当前填的值（不落库）连一次：服务账号能绑上、能列出多少人。"""
        cfg = {**self._ldap_merged({**params, "enabled": False}), "enabled": True}
        entries = self._ldap_call(ldap_auth.directory, cfg)
        return {"ok": True, "user_count": len(entries)}

    def ldap_directory(self) -> dict[str, Any]:
        """管理端的域账号对照表。顺手刷新侧栏角标的待处理数，绑定 / 开号后页面重读就是最新的。"""
        cfg = self.ldap_config()
        if not cfg["enabled"]:
            raise ControlPlaneError("LDAP is not enabled")
        view = self._directory_view(self._ldap_call(ldap_auth.directory, cfg), self._ldap_humans())
        state = self.ldap_sync_state()
        state["pending"] = self._pending_count(view)
        self._save_ldap_sync_state(state)
        return view

    def _ldap_humans(self) -> list[dict[str, Any]]:
        return [u for u in self.store.list_users() if u.get("kind") == "human" and u.get("lifecycle") != "archived"]

    def _directory_view(self, entries: list[dict[str, Any]], humans: list[dict[str, Any]]) -> dict[str, Any]:
        """域里每个人一行：已绑到哪个账号；没绑的给出同名的本地账号作为建议匹配；两者都没有
        就是「未开号」。另列本地有、域里对不上的账号。"""
        by_ldap = {u["ldap_username"]: u for u in humans if u.get("ldap_username")}
        unbound = {u["username"].lower(): u for u in humans if not u.get("ldap_username")}
        rows = []
        seen: set[str] = set()
        for entry in entries:
            bound = by_ldap.get(entry["ldap_username"])
            suggested = None if bound else unbound.get(entry["ldap_username"])
            if suggested:
                seen.add(suggested["id"])
            rows.append({
                **{k: entry[k] for k in ("ldap_username", "display_name", "mail", "department", "ou", "disabled")},
                "user": self._brief(bound),
                "suggested_user": self._brief(suggested),
            })
        directory_names = {e["ldap_username"] for e in entries}
        return {
            "entries": rows,
            # 没绑也没有同名域账号的；以及绑了、但域里已经查不到那个人的
            "unmatched_users": [
                self._brief(u) for u in humans
                if (u["ldap_username"] not in directory_names if u.get("ldap_username") else u["id"] not in seen)
            ],
        }

    @staticmethod
    def _pending_count(view: dict[str, Any]) -> int:
        """角标数：待确认的建议匹配 + 对不上的账号。「未开号」是常态，不算待办。"""
        return sum(1 for e in view["entries"] if e["suggested_user"]) + len(view["unmatched_users"])

    # ---- LDAP 定时同步 ---------------------------------------------------

    def ldap_sync_state(self) -> dict[str, Any]:
        saved = self.store.get_platform_setting(ldap_auth.SYNC_STATE_KEY)
        state = dict(saved) if isinstance(saved, dict) else {}
        state.setdefault("suspended_by_sync", [])
        state.setdefault("pending", 0)
        return state

    def _save_ldap_sync_state(self, state: dict[str, Any]) -> None:
        self.store.set_platform_setting(ldap_auth.SYNC_STATE_KEY, state, updated_by="ldap-sync")

    def ldap_sync_status(self) -> dict[str, Any]:
        state = self.ldap_sync_state()
        state["enabled"] = self.ldap_config()["enabled"]
        state["interval_sec"] = ldap_auth.SYNC_INTERVAL_SEC
        return state

    def sync_ldap_users(self) -> dict[str, Any]:
        """跟 AD 对一遍已绑定的账号：域里停用 / 删掉的人停用并踢下线，域里恢复的（且是同步停的）
        重新启用，AD 里改了姓名的显示名跟着改。LDAP 没开时什么都不做。"""
        cfg = self.ldap_config()
        if not cfg["enabled"]:
            return self.ldap_sync_status()
        state = self.ldap_sync_state()
        state["last_run_at"] = iso_utc()
        try:
            entries = ldap_auth.directory(cfg)
        except ldap_auth.LdapUnavailable as exc:
            state.update(ok=False, error=str(exc))
            self._save_ldap_sync_state(state)
            return self.ldap_sync_status()
        by_name = {e["ldap_username"]: e for e in entries}
        humans = self._ldap_humans()
        bound = [u for u in humans if u.get("ldap_username")]
        gone = {u["id"] for u in bound if by_name.get(u["ldap_username"], {}).get("disabled", True)}
        # 保险：目录读出来是空的，或一轮要停掉一半以上已绑定的人，多半是搜索库 / 过滤器配错了，不动手
        if bound and (not entries or (len(gone) > 2 and len(gone) * 2 > len(bound))):
            state.update(ok=False, error=(
                f"同步暂停：{len(gone)}/{len(bound)} 个已绑定的账号在目录里查不到或已停用，"
                "像是搜索库或过滤器配错了，确认后点「立即同步」"
            ))
            self._save_ldap_sync_state(state)
            return self.ldap_sync_status()
        auto = set(state["suspended_by_sync"])
        changes: dict[str, list[str]] = {"suspended": [], "resumed": [], "renamed": []}
        for user in bound:
            uid = user["id"]
            if uid in gone:
                if user.get("active"):
                    self.update_user(uid, active=False)
                    auto.add(uid)
                    changes["suspended"].append(user["username"])
                continue
            if not user.get("active") and uid in auto:
                self.update_user(uid, active=True)
                changes["resumed"].append(user["username"])
            auto.discard(uid)
            display = by_name[user["ldap_username"]]["display_name"]
            if display and display != user.get("display_name"):
                self.update_user(uid, display_name=display, from_directory=True)
                changes["renamed"].append(user["username"])
        state.update(
            ok=True, error=None, changes=changes,
            # 只留仍绑着、仍停着的；解绑或删号的不再归同步管
            suspended_by_sync=sorted(auto & {u["id"] for u in bound}),
            pending=self._pending_count(self._directory_view(entries, self._ldap_humans())),
        )
        self._save_ldap_sync_state(state)
        if any(changes.values()):
            log.info("ldap sync: %s", changes)
        return self.ldap_sync_status()

    def _ldap_entries(self, names: list[str]) -> dict[str, dict[str, Any]]:
        """域里查得到的那些（域账号名 → 条目）。多个时取一次整份目录，不逐个连。"""
        cfg = self.ldap_config()
        if not cfg["enabled"]:
            raise ControlPlaneError("LDAP is not enabled")
        if len(names) == 1:
            entry = self._ldap_call(ldap_auth.find, cfg, names[0])
            return {names[0]: entry} if entry else {}
        wanted = set(names)
        return {e["ldap_username"]: e for e in self._ldap_call(ldap_auth.directory, cfg) if e["ldap_username"] in wanted}

    def provision_ldap_users(
        self, params: dict[str, Any], push_projection: Callable[[str, dict[str, Any]], Any]
    ) -> dict[str, Any]:
        """给一批域账号开号，每人一个节点（管理端预览里分好）。逐个建，一个失败不影响其余，结果逐条回报。"""
        items = params.get("items")
        if not isinstance(items, list) or not items:
            raise ControlPlaneError("items is required")
        node_ids = [str(item.get("node_id") or "") for item in items]
        if not all(node_ids):
            raise ControlPlaneError("every item needs node_id")
        for node_id in set(node_ids):
            if self.store.get_node(node_id) is None:
                raise NotFoundError(f"node not found: {node_id}")
        names = [str(item.get("ldap_username") or "").strip().lower() for item in items]
        if not all(names):
            raise ControlPlaneError("every item needs ldap_username")
        if len(names) != len(set(names)):
            raise ConflictError("duplicate domain account in items")
        found = self._ldap_entries(names)
        results = []
        for item, name, node_id in zip(items, names, node_ids):
            row: dict[str, Any] = {"ldap_username": name}
            entry = found.get(name)
            if entry is None:
                results.append({**row, "ok": False, "error": f"domain account not found: {name}"})
                continue
            try:
                created = self.create_operator(
                    {
                        "username": str(item.get("username") or "").strip(),
                        "display_name": item.get("display_name") or entry["display_name"],
                        "node_id": node_id,
                        "ldap_username": name,
                    },
                    push_projection,
                    verify_ldap=False,
                )
            except (ControlPlaneError, ControlStoreError) as exc:
                results.append({**row, "ok": False, "error": str(exc)})
                continue
            results.append({**row, "ok": True, "operator": created["operator"], "warnings": created["warnings"]})
        return {"results": results, "created": sum(1 for r in results if r["ok"])}

    @staticmethod
    def _brief(user: dict[str, Any] | None) -> dict[str, Any] | None:
        if user is None:
            return None
        return {k: user.get(k) for k in ("id", "username", "display_name", "ldap_username", "lifecycle")}

    def bind_ldap_users(self, bindings: list[dict[str, Any]]) -> dict[str, Any]:
        """批量绑定 / 解绑。绑定前到域里确认这个人真的在。"""
        if not isinstance(bindings, list) or not bindings:
            raise ControlPlaneError("bindings is required")
        plan: dict[str, str | None] = {}
        for item in bindings:
            user_id = self._required(str(item.get("user_id") or ""), "user_id")
            name = str(item.get("ldap_username") or "").strip().lower() or None
            user = self.store.get_user(user_id)
            if user is None:
                raise NotFoundError(f"user not found: {user_id}")
            if user.get("kind") != "human":
                raise ControlPlaneError("digital employees cannot bind a domain account")
            plan[user_id] = name
        names = [n for n in plan.values() if n]
        if len(names) != len(set(names)):
            raise ConflictError("one domain account can only bind one user")
        if names:
            found = self._ldap_entries(names)
            missing = [n for n in names if n not in found]
            if missing:
                raise NotFoundError(f"domain account not found: {missing[0]}")
        self.store.set_user_ldap_usernames(plan)
        return {"operators": [self.operator_view(user_id) for user_id in plan]}

    def logout(self, node_token: str) -> dict[str, Any]:
        """登出：把这个人的会话代数推进一格，节点票立即作废。

        节点票是签名票、没有吊销名单，所以登出没法「删掉那一枚」——能做的是让
        该用户**此前签发的所有票**一齐过期。代价是这台用户的其他设备也一并退出，
        这是有意的：逐设备登出要维护一份会话表，而那正是本次要删掉的东西。
        """
        claims = self._user_claims_allow_expired(node_token)
        bumped = self.store.bump_user_session_epoch(str(claims["sub"]))
        if bumped:
            self._push_revocation(str(claims["sub"]))
        return {"logged_out": bool(bumped)}

    def _push_revocation(self, user_id: str) -> None:
        """会话代数推进后，把新投影立刻推给归属节点。

        节点票校验拿本地投影里的代数对账，投影平时靠心跳（15 秒一次）同步；不推的话
        登出 / 改密 / 停用前签发的票在节点上还能用到下一次心跳。推不到（节点离线、
        超时）只记日志不报错：登出本身已在库里生效，心跳对账会补上。
        """
        if self.notify_user_revoked is not None:
            self.notify_user_revoked(user_id)
        if self.push_projection is None:
            return
        user = self.store.get_user(user_id)
        assignment = self.store.get_user_assignment(user_id)
        if user is None or assignment is None:
            return
        try:
            result = self.push_projection(str(assignment["node_id"]), user)
        except Exception as error:  # noqa: BLE001 - 推送失败不能让登出/改密失败
            result = {"ok": False, "error": str(error)}
        if isinstance(result, dict) and result.get("ok") is False:
            log.warning(
                "revocation push to node %s for user %s failed, heartbeat will reconcile: %s",
                assignment["node_id"], user_id, result.get("error"),
            )

    # Admin UI/RPC adapters. Control Plane users are presented as operators there.
    def admin_node_list(self) -> list[dict[str, Any]]:
        return self.list_nodes()

    def admin_node_get(self, node_id: str) -> dict[str, Any]:
        return self.get_node(node_id)

    def admin_node_update(self, node_id: str, **changes: Any) -> dict[str, Any]:
        return self.update_node(node_id, **changes)

    def admin_operator_create(self, **params: Any) -> dict[str, Any]:
        return self.create_user(**params)

    def admin_operator_update(self, user_id: str, **changes: Any) -> dict[str, Any]:
        return self.update_user(user_id, **changes)

    def admin_operator_assign(self, user_id: str, node_id: str) -> dict[str, Any]:
        return self.assign_user(user_id, node_id)

    def refresh_node_token(self, node_token: str) -> dict[str, Any]:
        """用手里那枚节点票换一枚新的，无需再登录。

        只验签名与有效期（宽限见 ``_user_claims_allow_expired``），**不校验归属**：
        迁移后客户端手里那枚票还绑在旧节点上，拿旧票换新节点的票是正常动作，
        按 node_id 卡会把每次迁移都变成「要求重新登录」。归属由换票时重新签发
        的 ``assignment_revision`` 修正，节点侧照常对账。
        """
        claims = self._user_claims_allow_expired(node_token)
        user = self.store.get_user(str(claims["sub"]))
        # 停用 / 删除与登出 / 改密是两个码：客户端按码告诉用户为什么被退出。
        if user is None or not user["active"]:
            raise UserDisabledError("session user is inactive")
        # 票被登出/改密/停用作废之后不许再续，否则撤销形同虚设。
        if int(user.get("session_epoch") or 1) != int(claims["session_epoch"]):
            raise SessionRevokedError("session was revoked")
        return self._issue_session(user)

    def _user_claims_allow_expired(self, node_token: str) -> dict[str, Any]:
        """验一枚节点票并返回 claims；过期容忍一小段宽限。

        宽限是给「票刚过期、客户端正撞上一个 401」这种情况一条自愈路径。超过宽限
        就必须重新登录——节点票没有吊销名单，宽限本身就是这段窗口的全部代价。
        """
        try:
            return self.signer.verifier.verify_user_token(
                node_token, allow_expired_seconds=self._refresh_grace_seconds()
            )
        except NodeTokenError as error:
            raise AuthenticationError(str(error)) from error

    def _refresh_grace_seconds(self) -> int:
        return max(0, int(self.settings.node_access_refresh_grace_sec))

    def _issue_session(self, user: dict[str, Any]) -> dict[str, Any]:
        """给一个用户签一枚最新的节点票（登录与续期共用）。"""
        assignment = self.store.get_user_assignment(user["id"])
        if assignment is None:
            raise LoginError("user has no assigned execution node")
        node = self.store.get_node(assignment["node_id"])
        if node is None:
            raise LoginError("assigned execution node does not exist")
        node_token, node_expires_at = self.signer.issue_access_token(
            user_id=user["id"],
            node_id=node["id"],
            assignment_revision=int(assignment["revision"]),
            session_epoch=int(user.get("session_epoch") or 1),
            ttl_seconds=self.node_access_ttl_seconds,
        )
        return self._login_response(
            user=user,
            node=node,
            node_token=node_token,
            node_expires_at=node_expires_at,
            assignment_revision=int(assignment["revision"]),
        )

    # ---- runtime config -------------------------------------------------

    def migrate_stored_runtime_config(self) -> bool:
        """控制面启动时把库里存量的 runtime.config 改成现行格式（旧键名、旧分组结构），幂等。"""
        saved = self.store.get_platform_setting("runtime.config")
        if not (isinstance(saved, dict) and isinstance(saved.get("settings"), dict)):
            return False
        upgraded = _upgrade_stored_runtime_settings(dict(saved["settings"]))
        if upgraded == saved["settings"]:
            return False
        self.store.set_platform_setting(
            "runtime.config", {**saved, "settings": upgraded}, updated_by="migrate"
        )
        return True

    def runtime_config(self) -> dict[str, Any]:
        """当前要下发给节点的运行时配置；库里还没有就按进程环境写一份初始值。

        存量配置里可能留着早就退役的键（``isolation_default_mode`` 之类），每次读
        都过一遍白名单并回写，否则它们会一直跟着 revision 漂到节点上。
        """
        from awb_common.admin.platform_settings import SESSIONS_IDLE_MS_DEFAULT
        from awb_common.node_ops import NodeOperations

        saved = self.store.get_platform_setting("runtime.config")
        if isinstance(saved, dict) and isinstance(saved.get("settings"), dict):
            filtered = NodeOperations.filter_runtime_settings(dict(saved["settings"]))
            if filtered != saved["settings"]:
                saved = {**saved, "settings": filtered}
                self.store.set_platform_setting("runtime.config", saved, updated_by="sanitize")
            return saved
        settings_payload = {
            "public_base_url": str(self.settings.public_base_url or "").rstrip("/"),
            "auth_mode": os.environ.get("AWB_ENGINE_AUTH_MODE") or "gateway",
            # Codex 的认证模式单独一维。
            "codex_auth_mode": os.environ.get("AWB_CODEX_AUTH_MODE") or "gateway",
            "gateway_base_url": (os.environ.get("ANTHROPIC_BASE_URL") or "").rstrip("/") or None,
            "gateway_api_key": os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_AUTH_TOKEN") or None,
            "model_overrides": {},
            "model_groups": {},
            "default_model_group_id": "",
            "sessions_idle_ms": int(
                os.environ.get("AWB_SESSION_IDLE_MS") or SESSIONS_IDLE_MS_DEFAULT
            ),
            "upload_max_bytes": int(getattr(self.settings, "upload_max_bytes", 500 * 1024 * 1024)),
            "workspace_quota_enabled": bool(self.settings.workspace_quota_enabled),
            "workspace_quota_bytes": int(self.settings.workspace_quota_bytes or 0),
            "token_quota_5h": int(os.environ.get("AWB_TOKEN_QUOTA_5H") or 0),
            "token_quota_day_start": "09:00",
            "token_quota_timezone": "Asia/Shanghai",
            "gitlab_base_url": (os.environ.get("AWB_GITLAB_BASE_URL") or "").rstrip("/"),
            "gitlab_project_path": (os.environ.get("AWB_GITLAB_PROJECT_PATH") or "").strip("/"),
            "gitlab_token": os.environ.get("AWB_GITLAB_TOKEN") or None,
        }
        initial = {"revision": 1, "settings": settings_payload, "updated_at": None}
        self.store.set_platform_setting("runtime.config", initial, updated_by="bootstrap")
        return initial

    def runtime_settings(self) -> dict[str, Any]:
        desired = self.runtime_config()
        nodes = [
            {
                "node_id": node["id"],
                "desired_revision": int(node.get("desired_config_revision") or desired["revision"]),
                "applied_revision": int(node.get("applied_config_revision") or 0),
                "status": node.get("config_sync_status") or "pending",
                "error": node.get("config_sync_error"),
                "applied_at": node.get("config_applied_at"),
            }
            for node in self.list_nodes()
        ]
        return {**desired, "sync": {"nodes": nodes, "all_applied": bool(nodes) and all(row["status"] == "applied" and row["applied_revision"] == desired["revision"] for row in nodes)}}

    def update_runtime_settings(self, params: dict[str, Any]) -> dict[str, Any]:
        params = {key: value for key, value in params.items() if key != "node_id"}
        from awb_common.node_ops import NodeOperations
        from awb_common.admin.platform_settings import (
            MODEL_CONTEXT_MAX, MODEL_CONTEXT_MIN,
            SESSIONS_IDLE_MS_MAX, SESSIONS_IDLE_MS_MIN,
            TOKEN_QUOTA_MAX,
            UPLOAD_MAX_BYTES_MAX, UPLOAD_MAX_BYTES_MIN, WORKSPACE_QUOTA_BYTES_MAX,
            normalize_context_window,
        )

        allowed = NodeOperations.SETTINGS_PATCH_KEYS - {"clear_gateway_api_key", "clear_gitlab_token"}
        # 两个引擎的认证模式各一维（下发给节点时 cp 侧只搬值，真正的模式切换在节点）。
        allowed = allowed | {"auth_mode", "codex_auth_mode"}
        unknown = set(params) - allowed - {"clear_gateway_api_key", "clear_gitlab_token"}
        if unknown:
            raise ControlPlaneError("unsupported runtime settings: " + ", ".join(sorted(unknown)))
        current = self.runtime_config()
        values = dict(current["settings"])
        values.update({key: value for key, value in params.items() if key in allowed})
        from awb_common.admin.platform_settings import validate_quota_schedule
        try:
            start, timezone = validate_quota_schedule(
                values.get("token_quota_day_start", "09:00"),
                values.get("token_quota_timezone", "Asia/Shanghai"),
            )
        except ValueError as exc:
            raise ControlPlaneError(str(exc)) from exc
        values.update(token_quota_day_start=start, token_quota_timezone=timezone)
        if params.get("clear_gateway_api_key"):
            values["gateway_api_key"] = None
        if params.get("clear_gitlab_token"):
            values["gitlab_token"] = None
        for key, low, high in (
            ("sessions_idle_ms", SESSIONS_IDLE_MS_MIN, SESSIONS_IDLE_MS_MAX),
            ("upload_max_bytes", UPLOAD_MAX_BYTES_MIN, UPLOAD_MAX_BYTES_MAX),
            ("workspace_quota_bytes", 0, WORKSPACE_QUOTA_BYTES_MAX),
            ("token_quota_5h", 0, TOKEN_QUOTA_MAX),
        ):
            # 老部署的 runtime.config 里没有后加的键，缺就按 0 处理（token 额度 0 = 不限）。
            number = int(values.get(key) or 0)
            if number < low or number > high:
                raise ControlPlaneError(f"{key} must be {low}-{high}")
            values[key] = number
        # model_overrides 一律从覆盖表重算，忽略调用方传进来的值：表是事实，
        # 配置里那份只是推给节点的副本，留第二个写入口就会两边慢慢对不上。
        # wire 形状 {engine: {model_id: {...}}}，两个引擎各一份。
        overrides: dict[str, dict[str, dict[str, Any]]] = {}
        for engine in VALID_ENGINES:
            per_engine: dict[str, dict[str, Any]] = {}
            for model_id, override in self.store.model_override_map(engine=engine).items():
                context = override.get("context_window")
                if context is not None:
                    context = int(context)
                    if not MODEL_CONTEXT_MIN <= context <= MODEL_CONTEXT_MAX:
                        raise ControlPlaneError(
                            f"model override {engine}/{model_id} context_window is invalid"
                        )
                    override["context_window"] = normalize_context_window(str(model_id), context)
                per_engine[model_id] = override
            overrides[engine] = per_engine
        values["model_overrides"] = overrides
        # 档位探测结果：CP 是事实源，原样下发（探测由执行节点跑完再回推到这里）。
        # 不做二次校验——它是上游实测，值域由探测模块按引擎裁剪过。
        probes = values.get("effort_probes")
        if not isinstance(probes, dict):
            values["effort_probes"] = {}
        groups = values.get("model_groups") or {}
        if not isinstance(groups, dict):
            raise ControlPlaneError("model_groups must be an object")
        normalized_groups: dict[str, dict[str, list[str]]] = {}
        for group_id, per_engine in groups.items():
            if not isinstance(per_engine, dict):
                raise ControlPlaneError(f"model group {group_id} must map to {{engine: [model ids]}}")
            per_engine_out: dict[str, list[str]] = {}
            for engine, model_ids in per_engine.items():
                if engine not in VALID_ENGINES:
                    raise ControlPlaneError(f"model group {group_id} has unknown engine {engine}")
                if not isinstance(model_ids, list) or any(not isinstance(m, str) for m in model_ids):
                    raise ControlPlaneError(
                        f"model group {group_id}/{engine} must map to a list of model ids"
                    )
                per_engine_out[str(engine)] = list(model_ids)
            normalized_groups[str(group_id)] = per_engine_out
        values["model_groups"] = normalized_groups
        groups = normalized_groups
        default_group = values.get("default_model_group_id") or ""
        if not isinstance(default_group, str):
            raise ControlPlaneError("default_model_group_id must be a string")
        if default_group and default_group not in groups:
            raise ControlPlaneError(f"unknown default model group: {default_group}")
        values["default_model_group_id"] = default_group
        desired = {
            "revision": int(current["revision"]) + 1,
            "settings": values,
            "updated_at": iso_utc(),
        }
        self.store.set_platform_setting("runtime.config", desired, updated_by="admin")
        for node in self.list_nodes():
            self.store.update_node(
                node["id"], desired_config_revision=desired["revision"],
                config_sync_status="pending", config_sync_error=None,
            )
        return self.runtime_settings()

    def record_node_config_sync(
        self,
        *,
        node_id: str,
        reported_revision: int | None,
        status: str | None,
        error: str | None,
    ) -> dict[str, Any]:
        """按节点上报的 revision / 状态记一次配置同步，并回带该发给它的配置。"""
        desired = self.runtime_config()
        revision = int(desired["revision"])
        reported = max(0, int(reported_revision or 0))
        resolved = str(status or ("applied" if reported == revision else "pending"))
        if reported == revision and resolved == "applied":
            self.store.update_node(
                node_id,
                desired_config_revision=revision,
                applied_config_revision=reported,
                config_sync_status="applied",
                config_sync_error=None,
                config_applied_at=iso_utc(),
            )
        elif resolved == "failed":
            self.store.update_node(
                node_id,
                desired_config_revision=revision,
                applied_config_revision=reported,
                config_sync_status="failed",
                config_sync_error=str(error or "runtime config apply failed")[:2000],
            )
        else:
            self.store.update_node(
                node_id,
                desired_config_revision=revision,
                applied_config_revision=reported,
                config_sync_status="pending",
                config_sync_error=None,
            )
        return {
            "runtime_config": desired,
            "config_sync": {
                "desired_revision": revision,
                "applied_revision": reported,
                "status": resolved,
                "error": error,
            },
        }

    # ---- nodes ----------------------------------------------------------

    def list_nodes_with_user_counts(self) -> list[dict[str, Any]]:
        """管理端节点表：心跳过期算离线，心跳里的资源快照摊平成字段，带上归属账号数。"""
        counts: dict[str, int] = {}
        for user in self.store.list_users():
            node_id = user.get("home_node_id")
            if node_id:
                counts[node_id] = counts.get(node_id, 0) + 1
        result: list[dict[str, Any]] = []
        for node in self.list_nodes():
            status = node.get("status") or "offline"
            heartbeat = node.get("last_heartbeat_at")
            if heartbeat and status == "online":
                try:
                    age = (datetime.now(timezone.utc) - datetime.fromisoformat(str(heartbeat))).total_seconds()
                    if age > self.settings.node_offline_after_sec:
                        status = "offline"
                except ValueError:
                    status = "offline"
            metadata = node.get("metadata") or {}
            resources = metadata.get("resources") or {}
            system = resources.get("system") if isinstance(resources, dict) else {}
            system = system if isinstance(system, dict) else {}
            cpu = system.get("cpu") if isinstance(system.get("cpu"), dict) else {}
            memory = system.get("memory") if isinstance(system.get("memory"), dict) else {}
            disk = system.get("disk") if isinstance(system.get("disk"), dict) else {}
            memory_total = int(memory.get("total_bytes") or 0)
            memory_used = int(memory.get("used_bytes") or 0)
            disk_total = int(disk.get("total_bytes") or 0)
            disk_used = int(disk.get("used_bytes") or 0)
            operators = resources.get("operators") if isinstance(resources, dict) else []
            process_count = sum(
                int(
                    row.get("process_count")
                    or ((row.get("claude") or {}).get("process_count") if isinstance(row.get("claude"), dict) else 0)
                    or 0
                )
                for row in (operators if isinstance(operators, list) else [])
                if isinstance(row, dict)
            )
            # 各 operator 两引擎桶里报上来的活会话数。显式 available=false 的是「这次没
            # 采到」（心跳不再逐个探测 daemon），不计入 —— 全都没采到时留 None，别回落到
            # 那个恒空的 DB 计数装成 0。
            counted_engines = [
                bucket.get("live_sessions")
                for row in (operators if isinstance(operators, list) else [])
                if isinstance(row, dict)
                for bucket in (row.get("claude"), row.get("codex"))
                if isinstance(bucket, dict) and isinstance(bucket.get("live_sessions"), dict)
            ]
            known_sessions = [
                int(row.get("count") or 0)
                for row in counted_engines
                if row.get("available") is not False
            ]
            active_sessions = sum(known_sessions) if known_sessions else None
            result.append(
                {
                    # 心跳里的整份 metadata 不进这个视图：它和下面摊平后的 resource
                    # 是同一份内容，而管理端只读摊平那一份。资源页每 5 秒轮询一次
                    # 这个接口，带上原始快照等于每次多传近一半的死重。
                    **{key: value for key, value in node.items() if key != "metadata"},
                    "status": status,
                    "version": node.get("server_version"),
                    "users_count": counts.get(node["id"], 0),
                    "resource": {
                        "cpu_percent": cpu.get("usage_percent"),
                        "memory_used_bytes": memory_used or None,
                        "memory_total_bytes": memory_total or None,
                        "memory_percent": round(memory_used / memory_total * 100, 1) if memory_total else None,
                        "disk_used_bytes": disk_used or None,
                        "disk_total_bytes": disk_total or None,
                        "disk_percent": round(disk_used / disk_total * 100, 1) if disk_total else None,
                        "active_sessions": active_sessions,
                        "process_count": process_count,
                        "collected_at": resources.get("cached_at") if isinstance(resources, dict) else None,
                    },
                }
            )
        return result

    # ---- operators ------------------------------------------------------

    def operator_view(self, identifier: str) -> dict[str, Any]:
        """管理端账号视图：库里的账号 + 归属节点心跳里报上来的那份运行时资源。"""
        user = self.store.get_user(identifier) or self.store.get_user_by_username(identifier)
        if user is None:
            raise NotFoundError(f"user not found: {identifier}")
        return self._operator_views([user])[str(user["id"])]

    def _operator_views(self, users: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
        """批量拼装账号视图，按 user_id 索引。

        ``operator_view`` 与 ``list_operators`` 共用这一条路径：归属（assignments）、
        分组、节点各查一次，运行时资源在内存里索引，之后纯 map 拼装——列表页的
        SQL statement 数因此不随账号数增长。
        """
        if not users:
            return {}
        assignments = self.store.assignments_for_users([str(user["id"]) for user in users])
        groups = {
            str(group["id"]): group["name"] for group in self.store.list_model_groups()
        }
        node_ids = {
            str(assignment["node_id"]) for assignment in assignments.values() if assignment
        }
        nodes = {
            node["id"]: node for node in self.store.list_nodes() if node["id"] in node_ids
        }

        # 节点心跳资源快照的行按 operator_id 或 name 对上账号（operator_id 优先，
        # 与逐用户扫描时代同一判定）；一键多行先到先得。统一摊平成一张索引。
        resource_index: dict[str, dict[str, Any]] = {}
        for node in nodes.values():
            resources = (node.get("metadata") or {}).get("resources") or {}
            operators = resources.get("operators") if isinstance(resources, dict) else []
            for row in operators if isinstance(operators, list) else []:
                if not isinstance(row, dict):
                    continue
                key = str(row.get("operator_id") or row.get("name") or "")
                if key:
                    resource_index.setdefault(key, row)

        views: dict[str, dict[str, Any]] = {}
        for user in users:
            user_id = str(user["id"])
            username = str(user["username"])
            assignment = assignments.get(user_id)
            node = nodes.get(str(assignment["node_id"])) if assignment else None
            resource_user = (
                resource_index.get(username) or resource_index.get(user_id) or {}
            )
            disk = resource_user.get("disk") if isinstance(resource_user.get("disk"), dict) else {}
            # 活跃会话数按引擎分别上报，这里求和。只读 claude 会让 Codex 会话在管理端恒记 0。
            #
            # 引擎桶会明确上报 available：心跳不再逐个 operator 去问 daemon（那只见于按需
            # 快照），所以「没探过」会以 available=false 出现。那种「不知道」必须留成 null，
            # 不能塌成 0 —— 否则管理端会把「没采集」显示成「一个会话都没有」，看起来像
            # 这条业务指标真的是零。
            engine_live = [
                (resource_user.get(engine) or {}).get("live_sessions")
                for engine in ("claude", "codex")
                if isinstance(resource_user.get(engine), dict)
            ]
            known_counts = [
                int(row.get("count") or 0)
                for row in engine_live
                if isinstance(row, dict) and row.get("available")
            ]
            live_sessions = sum(known_counts) if known_counts else None
            group_id = user.get("model_group_id") or None
            views[user_id] = {
                **user,
                "name": username,
                "home_node_id": assignment["node_id"] if assignment else None,
                "home_node_name": node.get("name") if node else None,
                "assignment_revision": assignment["revision"] if assignment else None,
                "unix_user": resource_user.get("unix_user"),
                "unix_uid": resource_user.get("unix_uid"),
                "unix_gid": resource_user.get("unix_gid"),
                "workspace_count": len(disk.get("workspaces") or []),
                # 个人目录占用和配额：管理端「空间清理」按这几个筛账号；节点没报上来时为 null
                "disk_used_bytes": disk.get("total_usage_bytes"),
                "disk_quota_bytes": disk.get("quota_bytes") if disk.get("quota_enabled") else None,
                "disk_quota_percent": disk.get("quota_used_percent") if disk.get("quota_enabled") else None,
                "session_count": live_sessions,
                "last_session_at": resource_user.get("last_activity_at"),
                # 模型分组：null = 没挂组 = 目录全放行。
                "model_group_id": group_id,
                "model_group_name": groups.get(str(group_id)) if group_id else None,
            }
        return views

    def list_operators(self) -> list[dict[str, Any]]:
        """管理端账号列表。批量取数：SQL statement 数不随账号数增长。"""
        users = self.store.list_users()
        views = self._operator_views(users)
        return [views[str(user["id"])] for user in users]

    def projection_payload(self, user: dict[str, Any]) -> dict[str, Any]:
        assignment = self.store.get_user_assignment(user["id"])
        if assignment is None:
            raise ControlPlaneError("user has no assigned execution node")
        return {
            "user_id": user["id"],
            "username": user["username"],
            "display_name": user.get("display_name") or user["username"],
            "active": bool(user.get("active", True)),
            "lifecycle": str(user.get("lifecycle") or "active"),
            "model_group_id": user.get("model_group_id") or None,
            "kind": user["kind"],
            "assignment_revision": int(assignment["revision"]),
            "session_epoch": int(user.get("session_epoch") or 1),
        }

    def create_operator(
        self,
        params: dict[str, Any],
        push_projection: Callable[[str, dict[str, Any]], Any],
        *,
        verify_ldap: bool = True,
    ) -> dict[str, Any]:
        node_id = str(params.get("home_node_id") or params.get("node_id") or "")
        if not node_id:
            raise ControlPlaneError("home_node_id is required")
        result = self.create_user(
            username=str(params.get("username") or params.get("name") or ""),
            display_name=params.get("display_name"),
            node_id=node_id,
            active=bool(params.get("active", True)),
            ldap_username=params.get("ldap_username"),
            verify_ldap=verify_ldap,
        )
        projection = push_projection(node_id, result["user"])
        warnings = list(result.get("warnings") or [])
        if isinstance(projection, dict) and projection.get("ok") is False:
            warnings.append("node_projection_pending")
        return {
            "operator": self.operator_view(result["user"]["id"]),
            "initial_password": result["initial_password"],
            "warnings": warnings,
            "projection": projection,
        }

    def assign_operator(
        self,
        params: dict[str, Any],
        push_projection: Callable[[str, dict[str, Any]], Any],
        stop_runtime: Callable[[str, str], Any],
    ) -> dict[str, Any]:
        current = self.operator_view(operator_identifier(params))
        previous_node_id = str(current.get("home_node_id") or "")
        target_node_id = str(params.get("home_node_id") or params.get("node_id") or "")
        result = self.assign_user(current["id"], target_node_id)
        if previous_node_id and previous_node_id != target_node_id:
            # 旧节点上的运行时停不掉不该拦住迁移：账号已经挂到新节点了。
            try:
                stop_runtime(previous_node_id, current["id"])
            except ControlPlaneError:
                pass
        user = self.store.get_user(current["id"]) or current
        projection = push_projection(target_node_id, user)
        warnings = list(result.get("warnings") or [])
        if isinstance(projection, dict) and projection.get("ok") is False:
            warnings.append("node_projection_pending")
        return {
            "operator": self.operator_view(current["id"]),
            "warnings": warnings,
            "projection": projection,
        }

    def operator_migration_plan(self, params: dict[str, Any]) -> dict[str, Any]:
        """迁移预检：只读，返回 blockers/warnings 供管理端确认后再动手。"""
        from awb_cp.operator_migration import build_plan

        if self.migration_transport is None:
            raise ControlPlaneError("migration transport is not configured")
        return build_plan(self, params)

    def start_operator_migration(self, params: dict[str, Any]) -> dict[str, Any]:
        """启动一次迁移（后台线程跑）。返回作业行，管理端按 id 轮询进度。

        上次迁到同一目标失败留下的暂存会被接着用（只补缺的）；上次迁到别的节点失败的，
        那边的暂存顺手清掉，免得没人记得、白占一份账号体积。
        """
        import threading

        from awb_cp.operator_migration import build_plan, run_migration

        if self.migration_transport is None:
            raise ControlPlaneError("migration transport is not configured")
        plan = build_plan(self, params)
        if plan["blockers"]:
            raise ControlPlaneError(
                "migration blocked: " + ", ".join(plan["blockers"])
            )
        user_id = plan["user_id"]
        existing = self.store.active_migration_for_user(user_id)
        if existing is not None:
            raise ControlPlaneError(
                f"a migration is already running for this user: {existing['id']}"
            )
        previous = self.store.latest_migration_for_user(user_id)
        if (
            previous is not None
            and previous["state"] == "failed"
            and not previous["flipped"]
            and previous["target_node_id"] != plan["target_node_id"]
        ):
            try:
                self.migration_transport.clear_staging(previous["target_node_id"], user_id)
            except Exception:  # noqa: BLE001 — 清不掉不挡新迁移
                logging.getLogger("awb.cp.migration").warning(
                    "clearing stale staging on %s failed", previous["target_node_id"]
                )
        migration = self.store.create_migration(
            user_id, plan["source_node_id"], plan["target_node_id"]
        )

        def _run() -> None:
            try:
                run_migration(self, self.store, migration)
            except Exception:  # noqa: BLE001 — 线程里绝不能让异常逃逸
                logging.getLogger("awb.cp.migration").exception(
                    "migration thread crashed: %s", migration["id"]
                )
                self.store.update_migration(
                    migration["id"],
                    state="failed",
                    error_text="migration thread crashed",
                )

        threading.Thread(
            target=_run, name=f"migration-{migration['id']}", daemon=True
        ).start()
        return {"migration": migration, "plan": plan}

    def cancel_operator_migration(self, params: dict[str, Any]) -> dict[str, Any]:
        """请求取消一个还没冻结的迁移；编排在一秒内看到并收手、删掉目标暂存。"""
        from awb_cp.control_store import MIGRATION_UNFROZEN_PHASES

        migration = self._migration_param(params)
        if migration["state"] != "running":
            raise ControlPlaneError("only a running migration can be cancelled")
        if migration["phase"] not in MIGRATION_UNFROZEN_PHASES:
            raise ControlPlaneError("账号已冻结，正在切换节点，不能再取消")
        return {"migration": self.store.update_migration(migration["id"], cancel_requested=True)}

    def discard_migration_staging(self, params: dict[str, Any]) -> dict[str, Any]:
        """放弃续传：删掉一次失败迁移留在目标节点上的暂存。"""
        if self.migration_transport is None:
            raise ControlPlaneError("migration transport is not configured")
        migration = self._migration_param(params)
        if migration["state"] != "failed" or migration["flipped"]:
            raise ControlPlaneError("only a failed migration leaves staging to discard")
        if self.store.active_migration_for_user(migration["user_id"]) is not None:
            raise ControlPlaneError("a migration is running for this user")
        result = self.migration_transport.clear_staging(migration["target_node_id"], migration["user_id"])
        return {"migration": migration, "cleanup": result}

    def _migration_param(self, params: dict[str, Any]) -> dict[str, Any]:
        migration_id = str(params.get("migration_id") or params.get("id") or "").strip()
        if not migration_id:
            raise ControlPlaneError("migration_id is required")
        migration = self.store.get_migration(migration_id)
        if migration is None:
            raise NotFoundError(f"migration not found: {migration_id}")
        return migration

    def operator_migration_status(self, params: dict[str, Any]) -> dict[str, Any]:
        migration_id = str(
            params.get("migration_id") or params.get("id") or ""
        ).strip()
        if migration_id:
            migration = self.store.get_migration(migration_id)
            if migration is None:
                raise NotFoundError(f"migration not found: {migration_id}")
            return {"migration": migration}
        user_id = operator_identifier(params)
        if not user_id:
            raise ControlPlaneError("migration_id or user_id is required")
        return {
            "migration": self.store.latest_migration_for_user(user_id),
        }

    def cleanup_migrated_source(self, params: dict[str, Any]) -> dict[str, Any]:
        """删掉源节点上某用户的账号和数据，只留本节点的历史用量（迁移成功后的显式收尾）。

        只在「该用户当前已不在这个节点上」时允许，避免误删正在用的数据。
        """
        if self.migration_transport is None:
            raise ControlPlaneError("migration transport is not configured")
        user_id = operator_identifier(params)
        migration_id = str(params.get("migration_id") or "").strip()
        if migration_id:
            migration = self.store.get_migration(migration_id)
            if migration is None:
                raise NotFoundError(f"migration not found: {migration_id}")
            if migration["state"] != "succeeded":
                raise ControlPlaneError("only a succeeded migration can be cleaned up")
            user_id = migration["user_id"]
            source_node_id = migration["source_node_id"]
        else:
            source_node_id = str(
                params.get("source_node_id") or params.get("node_id") or ""
            ).strip()
        current = self.operator_view(user_id)
        if not source_node_id:
            raise ControlPlaneError("source_node_id is required")
        if str(current.get("home_node_id") or "") == source_node_id:
            raise ControlPlaneError("user is still assigned to that node; refusing cleanup")
        self.refuse_while_migrating(user_id)
        result = self.migration_transport.remove_user(source_node_id, user_id)
        return {"user_id": user_id, "source_node_id": source_node_id, "cleanup": result}

    def set_operator_lifecycle(        self,
        identifier: str,
        lifecycle: str,
        *,
        reason: Any,
        notify_node: Callable[[dict[str, Any]], Any],
    ) -> dict[str, Any]:
        current = self.operator_view(identifier)
        node_result = notify_node(
            {"id": current["id"], "lifecycle": lifecycle, "reason": reason}
        )
        user = self.store.update_user(current["id"], lifecycle=lifecycle)
        # 停用/归档让 active 变 false，store 里已连带推进会话代数；把新代数也推给节点，
        # 否则在下一次心跳前恢复账号，停用前签发的旧票会跟着复活。
        if not user["active"]:
            self._push_revocation(user["id"])
        return {"operator": self.operator_view(user["id"]), "node": node_result}

    def delete_operator(self, identifier: str) -> dict[str, Any]:
        current = self.operator_view(identifier)
        self.refuse_while_migrating(current["id"])
        return {"deleted": self.store.delete_user(current["id"]), "name": current["username"]}

    def set_operator_model_group(
        self, params: dict[str, Any], push_projection: Callable[[str, dict[str, Any]], Any]
    ) -> dict[str, Any]:
        user_id = operator_identifier(params)
        if not user_id:
            raise ControlPlaneError("user_id is required")
        raw = params.get("group_id") if "group_id" in params else params.get("model_group_id")
        group_id = str(raw).strip() if raw else None
        user = self.store.set_user_model_group(user_id, group_id)
        assignment = self.store.get_user_assignment(user_id)
        warnings: list[str] = []
        if assignment:
            pushed = push_projection(str(assignment["node_id"]), user)
            if isinstance(pushed, dict) and pushed.get("ok") is False:
                warnings.append("node_projection_pending")
        return {"user": self.operator_view(user_id), "warnings": warnings}

    # ---- models ---------------------------------------------------------

    def model_group_overview(self) -> dict[str, Any]:
        """分组页要的全部数据。

        **没有「登记表」了**：哪些模型可用由当期目录回答，模型页会按引擎/模式把它算
        出来。这里只出分组、覆盖（含 ``manual`` 标记）与默认分组。
        """
        return {
            "groups": self.store.list_model_groups(),
            "overrides": {
                engine: self.store.model_override_map(engine=engine)
                for engine in VALID_ENGINES
            },
            "default_group_id": str(
                self.runtime_config()["settings"].get("default_model_group_id") or ""
            ),
        }

    def create_model_group(self, params: dict[str, Any]) -> dict[str, Any]:
        name = str(params.get("name") or "").strip()
        if not name:
            raise ControlPlaneError("name is required")
        if len(name) > MODEL_GROUP_NAME_MAX:
            raise ControlPlaneError("name too long")
        description = params.get("description")
        group = self.store.create_model_group(name=name, description=_group_description(description))
        models_param = _group_models_param(params)
        if models_param is not None:
            group = self.store.set_model_group_models(group["id"], models_param)
        self._sync_model_groups_to_nodes()
        return {"group": group, **self.model_group_overview()}

    def update_model_group(self, params: dict[str, Any]) -> dict[str, Any]:
        group_id = str(params.get("group_id") or params.get("id") or "").strip()
        if not group_id:
            raise ControlPlaneError("group_id is required")
        changes: dict[str, Any] = {}
        if params.get("name") is not None:
            name = str(params["name"]).strip()
            if not name:
                raise ControlPlaneError("name is required")
            if len(name) > MODEL_GROUP_NAME_MAX:
                raise ControlPlaneError("name too long")
            changes["name"] = name
        if "description" in params:
            changes["description"] = _group_description(params["description"])
        group = self.store.update_model_group(group_id, **changes)
        models_param = _group_models_param(params)
        if models_param is not None:
            group = self.store.set_model_group_models(group_id, models_param)
        self._sync_model_groups_to_nodes()
        return {"group": group, **self.model_group_overview()}

    def delete_model_group(self, params: dict[str, Any]) -> dict[str, Any]:
        """删组：只改控制面事实并提升 runtime revision。

        节点侧的收敛不走删组请求——挂组用户回落「不挂组 = 全放行」这件事，由下一次
        完整心跳的全量投影（``user_projections``）带下去（≤30 秒档）；离线节点恢复后
        首个心跳同样收敛，节点收不到也不回滚这里的删除。
        """
        group_id = str(params.get("group_id") or params.get("id") or "").strip()
        if not group_id:
            raise ControlPlaneError("group_id is required")
        removed = self.store.delete_model_group(group_id)
        if removed:
            # 挂在这个组上的用户在 users 表里已经 SET NULL 落回不挂组；下一次心跳
            # 的全量投影会把新状态带给节点，这里不再逐用户同步推。
            self._sync_model_groups_to_nodes()
        return {"deleted": removed, **self.model_group_overview()}

    def set_default_model_group(self, params: dict[str, Any]) -> dict[str, Any]:
        raw = params.get("group_id") if "group_id" in params else params.get("default_group_id")
        group_id = str(raw).strip() if raw else ""
        if group_id and self.store.get_model_group(group_id) is None:
            raise ControlPlaneError(f"model group not found: {group_id}")
        self._sync_model_groups_to_nodes()
        self.update_runtime_settings({"default_model_group_id": group_id})
        return self.model_group_overview()

    def set_model_override(self, params: dict[str, Any]) -> dict[str, Any]:
        from awb_common.admin.platform_settings import MODEL_CONTEXT_MAX, MODEL_CONTEXT_MIN, MODEL_ID_RE

        model_id = str(params.get("model_id") or params.get("id") or "").strip()
        if not model_id:
            raise ControlPlaneError("model_id is required")
        # 和节点同一条规则：整张覆盖表推给节点，一条不合规的 id 会让整次配置下发失败
        if not MODEL_ID_RE.match(model_id):
            raise ControlPlaneError("model_id must be 1-128 characters of letters, digits and ._:/-")
        engine = _model_engine(params)
        present = [key for key in MODEL_FIELD_COLUMNS if key in params]
        if not present:
            raise ControlPlaneError("model override fields are required")
        # 只写传进来的字段：标辅助模型这种单字段调用不该顺手清掉显示名和窗口覆盖。
        # 显式传 null 仍然是「清掉这一项」；辅助模型的互斥由 store 按引擎保证。
        fields = {MODEL_FIELD_COLUMNS[key]: params[key] for key in present}
        if fields.get("is_oneshot") is None and "oneshot" in params:
            fields["is_oneshot"] = False
        # 「手工添加模型」现在没有登记表可写：它就是这个引擎下的一份覆盖，带 is_manual
        # 标记。该标记让目录把它列出来（上游没报也算）。
        if fields.get("is_manual") is None and "manual" in params:
            fields["is_manual"] = bool(params["manual"])
        if "custom_efforts" in fields:
            fields["custom_efforts"] = _custom_efforts(fields["custom_efforts"], engine)
        display = fields.get("display_name_override")
        if display is not None and len(str(display).strip()) > MODEL_DISPLAY_NAME_MAX:
            raise ControlPlaneError(f"display_name must be {MODEL_DISPLAY_NAME_MAX} characters or fewer")
        # 先校验再落库：坏值一旦写进表，之后每次同步覆盖表都会在同步那一步失败
        context = fields.get("context_window")
        if context is not None:
            if isinstance(context, bool) or not isinstance(context, int) \
                    or not MODEL_CONTEXT_MIN <= context <= MODEL_CONTEXT_MAX:
                raise ControlPlaneError(
                    f"context_window must be an integer between {MODEL_CONTEXT_MIN} and {MODEL_CONTEXT_MAX}")
        self.store.set_model_attributes(model_id, engine=engine, **fields)
        return self._sync_model_overrides_to_nodes()

    def clear_model_override(self, params: dict[str, Any]) -> dict[str, Any]:
        model_id = str(params.get("model_id") or params.get("id") or "").strip()
        if not model_id:
            raise ControlPlaneError("model_id is required")
        engine = _model_engine(params)
        self.store.clear_model_attributes(model_id, engine=engine)
        return self._sync_model_overrides_to_nodes()

    def _sync_model_groups_to_nodes(self) -> None:
        """把分组表的当前样子推给各节点。

        表是事实，运行时配置里那份是给节点看的副本 —— 每次改完分组整体重算重推，
        不做增量，省得两边慢慢对不上（one-api 的 abilities 就是这么长出脏数据的）。

        wire 形状是 ``{group_id: {engine: [model_id]}}``：绑定按引擎分，节点侧据此
        按会话引擎过滤。
        """
        groups = {
            str(group["id"]): dict(group.get("model_ids") or {})
            for group in self.store.list_model_groups()
        }
        patch: dict[str, Any] = {"model_groups": groups}
        # 默认分组被删掉时一起清空，否则运行时配置里会留一个指向不存在分组的 id。
        current_default = str(self.runtime_config()["settings"].get("default_model_group_id") or "")
        if current_default and current_default not in groups:
            patch["default_model_group_id"] = ""
        self.update_runtime_settings(patch)

    def _sync_model_overrides_to_nodes(self) -> dict[str, Any]:
        """把覆盖表算出来的 override 线格式推给节点。

        wire 形状是 ``{engine: {model_id: {...}}}``：两个引擎各一份，节点按会话引擎
        取自己那一份。表是事实，配置里那份是副本。
        """
        overrides = {
            engine: self.store.model_override_map(engine=engine) for engine in VALID_ENGINES
        }
        return self.update_runtime_settings({"model_overrides": overrides})

    # ---- platform settings ----------------------------------------------

    def platform_settings(self) -> dict[str, Any]:
        """管理端设置页的全部内容，模型目录快照除外（那份由 app 层的快照管理器补上）。"""
        from awb_common.admin.platform_settings import (
            TOKEN_QUOTA_MAX,
            WORKSPACE_QUOTA_BYTES_MAX,
            normalize_override_map,
        )

        runtime = self.runtime_settings()
        values = runtime["settings"]
        gateway_secret = self._secret_view(values.get("gateway_api_key"))
        gitlab_secret = self._secret_view(values.get("gitlab_token"))
        return {
            "revision": runtime["revision"],
            "updated_at": runtime.get("updated_at"),
            "sync": runtime["sync"],
            "public_base_url": values.get("public_base_url"),
            "auth": {
                # 顶层保留 Claude 那份（既有调用方读它）；两个引擎的模式都在 engines 里。
                "mode": values.get("auth_mode") or "gateway",
                "modes": ["gateway", "claude_subscription"],
                "engines": {
                    engine: (values.get("auth_mode") if engine == DEFAULT_MODEL_ENGINE
                             else values.get("codex_auth_mode"))
                    or "gateway"
                    for engine in VALID_ENGINES
                },
            },
            "gateway": {
                "base_url": values.get("gateway_base_url"),
                "api_key_configured": gateway_secret["configured"],
                "api_key_fingerprint": gateway_secret["fingerprint"],
            },
            "session_policy": {
                "idle_ms": values.get("sessions_idle_ms"),
                "scope": "claude+codex",
            },
            "upload": {
                "max_bytes": values.get("upload_max_bytes"),
                "ssh_enabled": bool(values.get("upload_ssh_enabled")),
            },
            "workspace": {
                "quota_enabled": values.get("workspace_quota_enabled"),
                "quota_bytes": values.get("workspace_quota_bytes"),
                "quota_min_bytes": 0,
                "quota_max_bytes": WORKSPACE_QUOTA_BYTES_MAX,
            },
            "token_quota": {
                "quota_5h": values.get("token_quota_5h"),
                "day_start": values.get("token_quota_day_start", "09:00"),
                "timezone": values.get("token_quota_timezone", "Asia/Shanghai"),
                "quota_max": TOKEN_QUOTA_MAX,
            },
            "isolation": {"default_mode": "os_user_sandbox"},
            "gitlab": {
                "base_url": values.get("gitlab_base_url"),
                "project_path": values.get("gitlab_project_path"),
                "token_configured": gitlab_secret["configured"],
                "token_fingerprint": gitlab_secret["fingerprint"],
                "configured": bool(values.get("gitlab_base_url") and values.get("gitlab_project_path") and gitlab_secret["configured"]),
            },
            "model_overrides": {
                engine: normalize_override_map(self.store.model_override_map(engine=engine))
                for engine in VALID_ENGINES
            },
            # 档位探测结果（上游实测），管理端据此显示每模型真实支持的档位。
            "effort_probes": {
                engine: dict((values.get("effort_probes") or {}).get(engine) or {})
                for engine in VALID_ENGINES
            },
            # 辅助模型是挂在模型上的标记,每个引擎各一个,这里挑出来给管理端总览用。
            "oneshot": {
                engine: next(
                    (
                        mid
                        for mid, ov in self.store.model_override_map(engine=engine).items()
                        if ov.get("oneshot")
                    ),
                    None,
                )
                for engine in VALID_ENGINES
            },
        }

    def apply_platform_settings(self, params: dict[str, Any]) -> None:
        """应用控制面平台设置，并将运行时配置下发给节点。"""
        runtime_patch = dict(params)
        public_base_url = runtime_patch.pop("public_base_url", None)
        if public_base_url is not None:
            normalized = str(public_base_url).strip().rstrip("/")
            if normalized and not normalized.startswith(("http://", "https://")):
                raise ControlPlaneError("public_base_url must use http or https")
            current = self.runtime_config()
            values = dict(current["settings"])
            values["public_base_url"] = normalized
            self.store.set_platform_setting(
                "runtime.config",
                {
                    "revision": int(current["revision"]),
                    "settings": values,
                    "updated_at": iso_utc(),
                },
                updated_by="admin",
            )
        if runtime_patch:
            self.update_runtime_settings(runtime_patch)

    # ---- cross-node rollups ---------------------------------------------

    def _nodes_for_aggregation(self) -> list[dict[str, Any]]:
        """跨节点汇总（用量/额度/合规）要扇出的节点：跳过已停用的。

        已停用节点没有账号在跑，扇出去只会白白报错或拖慢整页；在线/离线的判断
        交给逐台请求自己失败，不在这里过滤——一台在用节点离线时其余节点要照常
        显示，不能整页失败。
        """
        return [node for node in self.list_nodes_with_user_counts() if node.get("status") != "disabled"]

    def quota_overview(self, fetch_quota: Callable[[str], Any]) -> dict[str, Any]:
        """跨节点汇总每个账号的 5 小时 token 额度与本档用量。

        额度存在账号归属的那台执行节点上（CP 只存平台默认值），所以按节点扇出。
        逐台失败不影响其余：一台离线不该让整张额度表打不开。还没下发到节点的账号
        照样列出来，只是没有覆盖值也没有用量。

        窗口是按行的：每个账号跟自己的订阅档，或者跟自己的首次使用时刻，没有全表
        共用的那个重置点。
        """
        users = self.store.list_users()
        by_node: dict[str, dict[str, Any]] = {}
        errors: list[dict[str, str]] = []
        nodes = [node for node in self._nodes_for_aggregation() if str(node.get("id") or "")]
        fetched = call_nodes([str(node["id"]) for node in nodes], lambda node_id: fetch_quota(node_id) or {})
        for node, (result, error) in zip(nodes, fetched):
            node_id = str(node.get("id") or "")
            if error is not None:
                if not isinstance(error, ControlPlaneError):
                    raise error
                errors.append(
                    {"node_id": node_id, "node_name": str(node.get("name") or node_id), "error": str(error)}
                )
                continue
            for row in (result or {}).get("operators") or []:
                if isinstance(row, dict) and row.get("name"):
                    by_node.setdefault(node_id, {})[str(row["name"])] = row

        rows: list[dict[str, Any]] = []
        for user in users:
            node_id = str(user.get("home_node_id") or "")
            node_row = by_node.get(node_id, {}).get(str(user["id"]))
            rows.append(
                {
                    "user_id": user["id"],
                    "username": user.get("username") or user["id"],
                    "lifecycle": user.get("lifecycle") or "active",
                    "kind": user["kind"],
                    "node_id": node_id,
                    "node_missing": node_row is None,
                    "token_quota_5h": (node_row or {}).get("token_quota_5h"),
                    "token_quota_limit": (node_row or {}).get("token_quota_limit"),
                    "token_quota_used": (node_row or {}).get("token_quota_used") or 0,
                    "token_quota_used_percent": (node_row or {}).get("token_quota_used_percent"),
                    "token_quota_resets_at": (node_row or {}).get("token_quota_resets_at"),
                }
            )
        rows.sort(key=lambda r: (-(r["token_quota_used_percent"] or 0), -r["token_quota_used"], r["username"]))
        return {"operators": rows, "errors": errors}

    def reset_token_quota(
        self, user_ids: Any, reset_on_node: Callable[[str], Any], client_ip: str | None
    ) -> dict[str, Any]:
        """清零这些账号本档 5 小时用量（窗口不动），每个成功的写一条重置记录。

        逐个转给账号的归属节点；一个失败不挡其余，失败的带原因返回。
        """
        if not isinstance(user_ids, list) or not user_ids:
            raise ControlPlaneError("user_ids required")
        results: list[dict[str, Any]] = []
        for user_id in user_ids:
            try:
                user = self.operator_view(str(user_id))
            except (ControlPlaneError, ControlStoreError) as error:
                results.append({"user_id": str(user_id), "ok": False, "error": str(error)})
                continue
            base = {"user_id": user["id"], "username": user.get("username") or user["id"]}
            try:
                done = reset_on_node(user["id"]) or {}
            except ControlPlaneError as error:
                results.append({**base, "ok": False, "error": str(error)})
                continue
            record = self.store.add_token_quota_reset(
                user_id=user["id"], username=base["username"], node_id=str(user.get("home_node_id") or ""),
                used_before=int(done.get("used_before") or 0), limit_tokens=done.get("limit"),
                window_start=done.get("window_start"), resets_at=done.get("resets_at"), client_ip=client_ip,
            )
            results.append({**base, "ok": True, "record": record})
        return {"results": results}

    def usage_overview(
        self, params: dict[str, Any], fetch_usage: Callable[[str, str, str], Any]
    ) -> dict[str, Any]:
        end = date.fromisoformat(str(params.get("end_date") or date.today().isoformat()))
        start = date.fromisoformat(
            str(
                params.get("start_date")
                or (end - timedelta(days=max(1, int(params.get("days") or 30)) - 1)).isoformat()
            )
        )
        if start > end:
            raise ControlPlaneError("start_date must not be after end_date")
        days = (end - start).days + 1
        users_by_id = {user["id"]: user["username"] for user in self.store.list_users()}
        daily_map: dict[str, dict[str, Any]] = {}
        model_map: dict[tuple[str, str], dict[str, Any]] = {}
        operator_map: dict[str, dict[str, Any]] = {}
        operator_nodes: dict[str, set[str]] = {}
        per_node: list[dict[str, Any]] = []
        total_fields = (
            "input_tokens",
            "output_tokens",
            "total_tokens",
            "cache_read_tokens",
            "cache_creation_tokens",
            "turns",
            "turns_with_usage",
            "sessions",
        )
        empty_totals: dict[str, Any] = {field: 0 for field in total_fields}
        empty_totals["total_cost_usd"] = 0.0
        empty_totals["operators"] = 0
        totals: dict[str, Any] = dict(empty_totals)
        failures: list[dict[str, str]] = []

        def _empty_totals() -> dict[str, Any]:
            return dict(empty_totals)

        def _remap_operators(rows: list[Any]) -> list[dict[str, Any]]:
            mapped: list[dict[str, Any]] = []
            for row in rows or []:
                if not isinstance(row, dict):
                    continue
                raw_name = str(row.get("operator") or "unknown")
                # 节点上没有账号记录的 id（账号迁走后留下的历史用量）显示成 ``op#<id>``。
                owner_id = raw_name[3:] if raw_name.startswith("op#") else raw_name
                name = users_by_id.get(owner_id, raw_name)
                daily_rows = []
                for daily_row in row.get("daily") or []:
                    if not isinstance(daily_row, dict):
                        continue
                    bucket = str(daily_row.get("day") or "")
                    if not bucket:
                        continue
                    daily_rows.append(
                        {
                            "day": bucket,
                            "total_tokens": int(daily_row.get("total_tokens") or 0),
                            "total_cost_usd": float(daily_row.get("total_cost_usd") or 0),
                        }
                    )
                mapped.append(
                    {
                        "operator": name,
                        "operator_id": owner_id if owner_id in users_by_id else "",
                        "input_tokens": int(row.get("input_tokens") or 0),
                        "output_tokens": int(row.get("output_tokens") or 0),
                        "cache_read_tokens": int(row.get("cache_read_tokens") or 0),
                        "cache_creation_tokens": int(row.get("cache_creation_tokens") or 0),
                        "total_tokens": int(row.get("total_tokens") or 0),
                        "total_cost_usd": float(row.get("total_cost_usd") or 0),
                        "turns": int(row.get("turns") or 0),
                        "daily": sorted(daily_rows, key=lambda item: item["day"]),
                    }
                )
            mapped.sort(key=lambda item: item["total_tokens"], reverse=True)
            return mapped

        def _copy_daily(rows: list[Any]) -> list[dict[str, Any]]:
            copied: list[dict[str, Any]] = []
            for row in rows or []:
                if not isinstance(row, dict):
                    continue
                key = str(row.get("day") or "")
                day_key = key[:10]
                if not key or day_key < start.isoformat() or day_key > end.isoformat():
                    continue
                copied.append(
                    {
                        "day": key,
                        "input_tokens": int(row.get("input_tokens") or 0),
                        "output_tokens": int(row.get("output_tokens") or 0),
                        "cache_read_tokens": int(row.get("cache_read_tokens") or 0),
                        "cache_creation_tokens": int(row.get("cache_creation_tokens") or 0),
                        "total_tokens": int(row.get("total_tokens") or 0),
                        "total_cost_usd": float(row.get("total_cost_usd") or 0),
                        "turns": int(row.get("turns") or 0),
                        "sessions": int(row.get("sessions") or 0),
                    }
                )
            copied.sort(key=lambda item: item["day"])
            return copied

        def _copy_models(rows: list[Any]) -> list[dict[str, Any]]:
            copied: list[dict[str, Any]] = []
            for row in rows or []:
                if not isinstance(row, dict):
                    continue
                copied.append(
                    {
                        "engine": str(row.get("engine") or ""),
                        "model": str(row.get("model") or "unknown"),
                        "input_tokens": int(row.get("input_tokens") or 0),
                        "output_tokens": int(row.get("output_tokens") or 0),
                        "cache_read_tokens": int(row.get("cache_read_tokens") or 0),
                        "cache_creation_tokens": int(row.get("cache_creation_tokens") or 0),
                        "total_tokens": int(row.get("total_tokens") or 0),
                        "total_cost_usd": float(row.get("total_cost_usd") or 0),
                        "turns": int(row.get("turns") or 0),
                    }
                )
            copied.sort(key=lambda item: item["total_tokens"], reverse=True)
            return copied

        nodes = [node for node in self._nodes_for_aggregation() if str(node.get("id") or "")]
        fetched = call_nodes(
            [str(node["id"]) for node in nodes],
            lambda node_id: fetch_usage(node_id, start.isoformat(), end.isoformat()),
        )
        for node, (usage, error) in zip(nodes, fetched):
            node_id = str(node.get("id") or "")
            node_name = str(node.get("name") or node_id)
            node_status = str(node.get("status") or "offline")
            if error is not None:
                if not isinstance(error, ControlPlaneError):
                    raise error
                message = str(error)
                failures.append({"node_id": node_id, "name": node_name, "error": message})
                per_node.append(
                    {
                        "node_id": node_id,
                        "name": node_name,
                        "status": node_status,
                        "error": message,
                        "totals": _empty_totals(),
                        "daily": [],
                        "models": [],
                        "per_operator": [],
                    }
                )
                continue
            if not isinstance(usage, dict):
                usage = {}
            node_totals = _empty_totals()
            raw_totals = usage.get("totals") or {}
            if not isinstance(raw_totals, dict):
                raw_totals = {}
            for field in total_fields:
                node_totals[field] = int(raw_totals.get(field) or 0)
                totals[field] += node_totals[field]
            node_totals["total_cost_usd"] = float(raw_totals.get("total_cost_usd") or 0)
            totals["total_cost_usd"] += node_totals["total_cost_usd"]
            node_daily = _copy_daily(usage.get("daily") or [])
            node_models = _copy_models(usage.get("models") or [])
            node_operators = _remap_operators(usage.get("per_operator") or [])
            node_totals["operators"] = len(node_operators)
            per_node.append(
                {
                    "node_id": node_id,
                    "name": node_name,
                    "status": node_status,
                    "totals": node_totals,
                    "daily": node_daily,
                    "models": node_models,
                    "per_operator": node_operators,
                }
            )
            for row in node_daily:
                key = str(row["day"])
                target = daily_map.setdefault(
                    key,
                    {
                        "day": key,
                        "input_tokens": 0,
                        "output_tokens": 0,
                        "cache_read_tokens": 0,
                        "cache_creation_tokens": 0,
                        "total_tokens": 0,
                        "total_cost_usd": 0.0,
                        "turns": 0,
                        "sessions": 0,
                    },
                )
                for field in (
                    "input_tokens",
                    "output_tokens",
                    "cache_read_tokens",
                    "cache_creation_tokens",
                    "total_tokens",
                    "turns",
                    "sessions",
                ):
                    target[field] += int(row.get(field) or 0)
                target["total_cost_usd"] += float(row.get("total_cost_usd") or 0)
            for row in node_models:
                # 跨节点合并的键带上引擎：同名模型不会跨引擎，但空模型名（codex
                # 协议不回模型）会，按 model 单键合并会把两个引擎的量堆成一条。
                key = (str(row["engine"]), str(row["model"]))
                target = model_map.setdefault(
                    key,
                    {
                        "engine": key[0],
                        "model": key[1],
                        "input_tokens": 0,
                        "output_tokens": 0,
                        "cache_read_tokens": 0,
                        "cache_creation_tokens": 0,
                        "total_tokens": 0,
                        "total_cost_usd": 0.0,
                        "turns": 0,
                    },
                )
                for field in (
                    "input_tokens",
                    "output_tokens",
                    "cache_read_tokens",
                    "cache_creation_tokens",
                    "total_tokens",
                    "turns",
                ):
                    target[field] += int(row.get(field) or 0)
                target["total_cost_usd"] += float(row.get("total_cost_usd") or 0)
            for row in node_operators:
                name = str(row["operator"])
                target = operator_map.setdefault(
                    name,
                    {
                        "operator": name,
                        "operator_id": str(row.get("operator_id") or ""),
                        "input_tokens": 0,
                        "output_tokens": 0,
                        "cache_read_tokens": 0,
                        "cache_creation_tokens": 0,
                        "total_tokens": 0,
                        "total_cost_usd": 0.0,
                        "turns": 0,
                        "daily": [],
                    },
                )
                if row.get("operator_id") and not target.get("operator_id"):
                    target["operator_id"] = str(row["operator_id"])
                operator_nodes.setdefault(name, set()).add(node_id)
                for field in (
                    "input_tokens",
                    "output_tokens",
                    "cache_read_tokens",
                    "cache_creation_tokens",
                    "total_tokens",
                    "turns",
                ):
                    target[field] += int(row.get(field) or 0)
                target["total_cost_usd"] += float(row.get("total_cost_usd") or 0)
                daily_values = target.setdefault("_daily", {})
                for daily_row in row.get("daily") or []:
                    bucket = str(daily_row.get("day") or "")
                    if not bucket:
                        continue
                    point = daily_values.setdefault(
                        bucket, {"day": bucket, "total_tokens": 0, "total_cost_usd": 0.0}
                    )
                    point["total_tokens"] += int(daily_row.get("total_tokens") or 0)
                    point["total_cost_usd"] += float(daily_row.get("total_cost_usd") or 0)
        totals["operators"] = len(operator_map)
        for target in operator_map.values():
            name = str(target["operator"])
            target["daily"] = sorted(target.pop("_daily", {}).values(), key=lambda row: row["day"])
            target["node_count"] = len(operator_nodes.get(name) or [])
        per_node.sort(key=lambda row: int((row.get("totals") or {}).get("total_tokens") or 0), reverse=True)
        return {
            "days": days,
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "granularity": "hour" if days == 1 else "day",
            "totals": totals,
            "daily": sorted(daily_map.values(), key=lambda row: row["day"]),
            "models": sorted(model_map.values(), key=lambda row: row["total_tokens"], reverse=True),
            "per_operator": sorted(operator_map.values(), key=lambda row: row["total_tokens"], reverse=True),
            "per_node": per_node,
            "node_failures": failures,
            "complete": not failures,
        }

    def compliance_overview(
        self, params: dict[str, Any], fetch_compliance: Callable[[str, int, int], Any]
    ) -> dict[str, Any]:
        """把各节点的引擎侧拒答记录汇成一张按人聚合的表。

        明细带 ``engine``：两个引擎的 ``category`` 取值空间和模型字段口径都不同，
        不标引擎就读不懂那一行。
        """
        raw_days = params.get("days")
        # days=0 是「全部」，不能用 `or 7` 兜底——0 会被当成没传。
        days = max(0, int(7 if raw_days is None else raw_days))
        limit = max(1, min(int(params.get("limit") or 200), 1000))
        users_by_id = {user["id"]: user["username"] for user in self.store.list_users()}
        per_operator: dict[str, dict[str, Any]] = {}
        hits: list[dict[str, Any]] = []
        failures: list[dict[str, str]] = []

        nodes = [node for node in self._nodes_for_aggregation() if str(node.get("id") or "")]
        fetched = call_nodes([str(node["id"]) for node in nodes],
                             lambda node_id: fetch_compliance(node_id, days, limit))
        for node, (data, error) in zip(nodes, fetched):
            node_id = str(node.get("id") or "")
            node_name = str(node.get("name") or node_id)
            if error is not None:
                if not isinstance(error, ControlPlaneError):
                    raise error
                failures.append({"node_id": node_id, "name": node_name, "error": str(error)})
                continue
            if not isinstance(data, dict):
                continue
            for row in data.get("per_operator") or []:
                if not isinstance(row, dict):
                    continue
                raw = str(row.get("operator") or "unknown")
                name = users_by_id.get(raw, raw)
                agg = per_operator.setdefault(
                    name,
                    {
                        "operator": name,
                        "operator_id": raw if raw in users_by_id else "",
                        "total_hits": 0,
                        "recent_hits": 0,
                        "last_hit_at": "",
                    },
                )
                agg["total_hits"] += int(row.get("total_hits") or 0)
                agg["recent_hits"] += int(row.get("recent_hits") or 0)
                last = str(row.get("last_hit_at") or "")
                if last > agg["last_hit_at"]:
                    agg["last_hit_at"] = last
            for row in data.get("hits") or []:
                if not isinstance(row, dict):
                    continue
                raw = str(row.get("operator") or "unknown")
                hits.append(
                    {
                        "id": str(row.get("id") or ""),
                        "operator": users_by_id.get(raw, raw),
                        "node": node_name,
                        "session_id": str(row.get("session_id") or ""),
                        "engine": str(row.get("engine") or ""),
                        "category": str(row.get("category") or ""),
                        "explanation": str(row.get("explanation") or ""),
                        "model": str(row.get("model") or ""),
                        "created_at": str(row.get("created_at") or ""),
                    }
                )

        rows = sorted(
            per_operator.values(),
            key=lambda item: (item["recent_hits"], item["last_hit_at"]),
            reverse=True,
        )
        hits.sort(key=lambda item: item["created_at"], reverse=True)
        return {
            "days": days,
            "per_operator": rows,
            "hits": hits[:limit],
            "failures": failures,
        }

    @staticmethod
    def _secret_view(value: Any) -> dict[str, Any]:
        import hashlib

        secret = str(value or "")
        return {
            "configured": bool(secret),
            "fingerprint": hashlib.sha256(secret.encode("utf-8")).hexdigest()[:12] if secret else None,
        }

    def _require_node_credential(self, node_id: str, credential: str) -> None:
        if not self.store.authenticate_node_credential(node_id, credential):
            raise AuthenticationError("invalid node credential")

    @staticmethod
    def _node_warnings(node: dict[str, Any] | None) -> list[str]:
        if node is None:
            return ["assigned_node_missing"]
        warnings: list[str] = []
        if node["status"] != "online":
            warnings.append("node_offline")
        return warnings

    @staticmethod
    def _login_response(
        *,
        user: dict[str, Any],
        node: dict[str, Any],
        node_token: str,
        node_expires_at: int,
        assignment_revision: int,
    ) -> dict[str, Any]:
        return {
            "node": {
                "id": node["id"],
                "url": node["public_url"],
                "status": node["status"],
                "assignment_revision": assignment_revision,
            },
            "node_token": node_token,
            "node_token_expires_at": ControlPlaneService._timestamp(node_expires_at),
            "user": user,
            "warnings": ControlPlaneService._node_warnings(node),
        }

    @staticmethod
    def _node_id(value: str) -> str:
        """节点 ID 的形状检查。自注册收的是外部输入，且它直接落主键列。

        长度按 ``nodes.id`` 的 ``VARCHAR(64)`` 卡死——超长在 MySQL 上是截断错误、在
        SQLite 上是静默存进去，两边行为不一样，宁可在这里就拒。
        """
        cleaned = str(value or "").strip()
        if not cleaned or len(cleaned) > 64:
            raise ValidationError("node_id must be 1-64 characters")
        if not re.fullmatch(r"[A-Za-z0-9._:-]+", cleaned):
            raise ValidationError("node_id may only contain letters, digits, dot, dash, underscore and colon")
        return cleaned

    @staticmethod
    def _required(value: str, name: str, limit: int | None = None) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValidationError(f"{name} is required")
        if limit is not None and len(cleaned) > limit:
            raise ValidationError(f"{name} must be {limit} characters or fewer")
        return cleaned

    @staticmethod
    def _username(value: str) -> str:
        cleaned = value.strip()
        if not USERNAME_RE.fullmatch(cleaned):
            raise ValidationError("username must be 1-64 characters of letters, digits, dot, dash or underscore")
        return cleaned

    @staticmethod
    def _password(value: str) -> str:
        if len(value) < 8:
            raise ValidationError("password must contain at least 8 characters")
        return value

    @staticmethod
    def _url(value: str) -> str:
        cleaned = value.strip().rstrip("/")
        if len(cleaned) > PUBLIC_URL_MAX:
            raise ValidationError(f"public_url must be {PUBLIC_URL_MAX} characters or fewer")
        parsed = urlparse(cleaned)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValidationError("public_url must be an absolute HTTP(S) URL")
        return cleaned

    @staticmethod
    def _timestamp(value: int) -> str:
        return datetime.fromtimestamp(value, timezone.utc).isoformat(timespec="seconds")
