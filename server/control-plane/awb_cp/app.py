from __future__ import annotations

import argparse
import contextvars
import functools
import gzip
import http.client
import json
import logging
import mimetypes
import os
import re
import shutil
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from threading import RLock
from typing import Annotated, Any
from urllib.parse import quote, unquote, urlencode

import anyio.to_thread
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from sqlalchemy.exc import DataError
from starlette.datastructures import Headers, MutableHeaders

from awb_common import json_codec
from awb_common.json_response import JSONResponse
from awb_common.config import Settings
from awb_common.roles import (
    CONTROL_PLANE_ROLES,
    EXECUTION_NODE_ROLES,
    normalize_role,
    route_available,
)
from awb_cp import ldap_auth
from awb_cp.admin_events import AdminEvents
from awb_cp.team import admin as team_admin
from awb_cp.team import channels as team_channels
from awb_cp.team.core import TeamError, error_response

# 控制面的应用日志入口。节点侧早就把 operator 压进 log_context，控制面这边一直是管理员
# 操作、没有 per-operator 上下文，所以只在失败路径上补方法名（见 control_rpc）。
log = logging.getLogger("awb.cp")


#: 保存运行配置（认证模式、覆盖、分组）会把 revision 加一、把节点标成 pending，
#: 节点只有下一次心跳才领到新配置并回报 applied（节点侧改 config_revision 的地方
#: 只有心跳，见 awb_node/agent.py 的 _apply_response）。这中间管理端点「刷新目录」，
#: 闸门拿到空集合就报「没有节点应用了当前配置」——用户看到的就是「每次切完认证模式
#: 刷新都失败」。所以有在线节点正等着领新配置时，先等它，别急着判失败。
#: 等多久 = 一个心跳周期 + 应用耗时 + 余量。耗时的两段：等下一次心跳（0..interval，
#: 默认 15s），然后是节点侧的 apply 本身——切认证模式要停这个引擎的全部 daemon、
#: 重建 proxy，lab 实测约 10s。两段相加才是「CP 看到 applied」的时刻，默认口径下
#: 实测 24.5s，所以地板给 30s；心跳间隔调大了这里跟着放宽。
MODEL_CATALOG_APPLY_WAIT_FLOOR_SEC = 30.0
MODEL_CATALOG_APPLY_BUDGET_SEC = 15.0


def _model_catalog_apply_wait_sec(settings: Any) -> float:
    interval = float(getattr(settings, "node_heartbeat_interval_sec", 15.0) or 15.0)
    return max(MODEL_CATALOG_APPLY_WAIT_FLOOR_SEC, interval + MODEL_CATALOG_APPLY_BUDGET_SEC)


class RpcBody(BaseModel):
    method: str
    params: dict[str, Any] | None = Field(default=None)


class LoginBody(BaseModel):
    username: str
    password: str


class NodeBody(BaseModel):
    node_id: str
    #: 节点自报的显示名。此前模型里没有这个字段，节点每次都在报、pydantic 静默丢掉
    #: ——结果是自注册建出来的节点只能叫 node_a，管理端因此必须人工先建节点才有名字。
    name: str | None = None
    public_url: str | None = None
    management_url: str | None = None
    server_version: str | None = None
    metadata: dict[str, Any] | None = None
    resources: dict[str, Any] | None = None
    config_revision: int | None = None
    config_sync_status: str | None = None
    config_sync_error: str | None = None


class NodeComplianceBody(BaseModel):
    node_id: str
    revision: str = Field(pattern=r"^[a-f0-9]{32}$")


class NodeClientLogBody(BaseModel):
    node_id: str
    operator: str
    params: dict[str, Any]


def _bearer(authorization: str | None) -> str:
    if not authorization:
        return ""
    parts = authorization.split(None, 1)
    return parts[1].strip() if len(parts) == 2 and parts[0].lower() == "bearer" else ""


def _control_plane_readiness(
    service: Any, key_path: Path, public_key_path: Path | None, objects: Any = None
) -> tuple[bool, dict[str, bool]]:
    dependencies = {
        "database": False,
        "signing_private_key": key_path.is_file() and os.access(key_path, os.R_OK),
        "signing_public_key": public_key_path is None or public_key_path.is_file(),
    }
    try:
        dependencies["database"] = bool(service.ping())
    except Exception:
        pass
    if objects is not None:
        try:
            objects.exists(".probe/ready")
            dependencies["object_store"] = True
        except Exception:
            dependencies["object_store"] = False
    return all(dependencies.values()), dependencies


#: CP 与节点之间是私网直连：系统代理（现场/开发机都可能配）不该掺和进来，
#: 尤其 Windows 注册表代理对 127.0.0.1 字面量默认不豁免，会把节点调用整个拦掉。
#: 一个空 ProxyHandler 的 opener 就是「绝不过代理」。CP→Node 的全部出站都走它。
_NODE_DIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

#: 迁移转发的发送块大小。http.client 默认 8KB 一块，几十 GB 就是几百万次小写。
_TRANSFER_BLOCK = 1024 * 1024


class _ReadReplyOnAbortMixin:
    """节点中途拒收（磁盘满、校验不过）会先回错误响应再断开，这边还在发请求体，
    只会拿到 Broken pipe。发送断了就停发、照常去读响应：真正的原因在那份响应里。
    节点是真没回包时，读响应照样报连接断开。"""

    def request(self, *args: Any, **kwargs: Any) -> None:
        try:
            super().request(*args, **kwargs)  # type: ignore[misc]
        except (BrokenPipeError, ConnectionResetError):
            pass


class _TransferHTTPConnection(_ReadReplyOnAbortMixin, http.client.HTTPConnection):
    pass


class _TransferHTTPSConnection(_ReadReplyOnAbortMixin, http.client.HTTPSConnection):
    pass


class _TransferHTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, req: Any) -> Any:
        return self.do_open(functools.partial(_TransferHTTPConnection, blocksize=_TRANSFER_BLOCK), req)


class _TransferHTTPSHandler(urllib.request.HTTPSHandler):
    def https_open(self, req: Any) -> Any:
        return self.do_open(
            functools.partial(_TransferHTTPSConnection, blocksize=_TRANSFER_BLOCK),
            req,
            context=self._context,
        )


_NODE_TRANSFER_OPENER = urllib.request.build_opener(
    urllib.request.ProxyHandler({}), _TransferHTTPHandler(), _TransferHTTPSHandler()
)


class _ProgressReader:
    """包住源节点的响应边读边数字节，转发给目标节点时顺带报进度。"""

    def __init__(self, raw: Any, on_progress: Any) -> None:
        self._raw = raw
        self._on_progress = on_progress
        self.done = 0

    def read(self, size: int = -1) -> bytes:
        data = self._raw.read(size if size and size > 0 else _TRANSFER_BLOCK)
        self.done += len(data)
        self._on_progress(self.done)
        return data


#: 日志导出整包上限：超过的文件记进 ``_errors.txt`` 并跳过，不把整台机器的日志塞进一次下载。
LOG_EXPORT_MAX_BYTES = 1024 * 1024 * 1024
#: 日志导出单文件上限。与节点 ``operator_diagnostics.EXPORT_MAX_BYTES_PER_FILE`` 对齐。
LOG_EXPORT_MAX_FILE_BYTES = 64 * 1024 * 1024

#: 登录这种小 JSON 的请求体上限：一个用户名 + 密码不可能这么大。
MAX_LOGIN_BODY_BYTES = 64 * 1024
#: 其余 JSON RPC 的上限。最大的正文是带 base64 内容的平台设置，远小于这个值。
MAX_JSON_BODY_BYTES = 8 * 1024 * 1024
#: 走原始字节流、自己限量的上传端点：不受上面的 JSON 上限约束。
_STREAMING_UPLOAD_PREFIXES = ("/admin/node-images/",)
_STREAMING_UPLOAD_PATHS = frozenset({"/admin/client-releases/assets"})
#: 团队附件、共享文件夹的文件上传（桌面和节点各一条）：先鉴权、再按块读并按各自的上限截断。
_STREAMING_UPLOAD_PATTERN = re.compile(
    r"/team/(v1/spaces/[^/]+/blobs|(node/)?v1/project-resources/[^/]+/files/content)"
)


class _GzipJson:
    """JSON 响应按客户端要求压缩（任务列表、收件箱这类接口几百 KB 到几 MB，压完小五到十倍）。

    只压整份一次发完的 JSON：文件下载、安装包、事件流原样放行，保留 Content-Length（下载进度要用）、不白耗 CPU。
    """

    MINIMUM_SIZE = 1024
    THREAD_SIZE = 128 * 1024

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http" or "gzip" not in Headers(scope=scope).get("accept-encoding", ""):
            await self.app(scope, receive, send)
            return
        held: dict[str, Any] | None = None

        async def gzip_json(message: dict[str, Any]) -> None:
            nonlocal held
            if message["type"] == "http.response.start":
                headers = Headers(raw=message["headers"])
                if (headers.get("content-type", "").startswith("application/json")
                        and "content-encoding" not in headers):
                    held = message  # 等看到 body 再决定压不压
                    return
            elif message["type"] == "http.response.body" and held is not None:
                start, held = held, None
                body = message.get("body", b"")
                if not message.get("more_body") and len(body) >= self.MINIMUM_SIZE:
                    body = (await anyio.to_thread.run_sync(gzip.compress, body, 6) if len(body) >= self.THREAD_SIZE
                            else gzip.compress(body, 6))
                    headers = MutableHeaders(raw=start["headers"])
                    headers["content-encoding"] = "gzip"
                    headers["content-length"] = str(len(body))
                    headers.add_vary_header("Accept-Encoding")
                    message = {**message, "body": body}
                await send(start)
            await send(message)

        await self.app(scope, receive, gzip_json)


class _BodySizeLimit:
    """在 FastAPI 解析请求体**之前**挡住超大 body。

    CP 是唯一实例，登录 / RPC / 发版上传都在鉴权前读 body；没有这道闸，一个匿名
    ``POST /rpc`` 或 ``POST /auth/login`` 带几个 GB 的 body 就能把控制面 OOM。
    上传端点自己先鉴权、再按块读，故豁免。
    """

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        path = scope.get("path") or ""
        if (path in _STREAMING_UPLOAD_PATHS or path.startswith(_STREAMING_UPLOAD_PREFIXES)
                or _STREAMING_UPLOAD_PATTERN.fullmatch(path)):
            await self.app(scope, receive, send)
            return
        limit = MAX_LOGIN_BODY_BYTES if path == "/auth/login" else MAX_JSON_BODY_BYTES
        for key, value in scope.get("headers") or ():
            if key == b"content-length" and value.isdigit() and int(value) > limit:
                await JSONResponse({"detail": "request body too large"}, status_code=413)(
                    scope, receive, send
                )
                return
        received = 0

        async def limited_receive() -> Any:
            nonlocal received
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body") or b"")
                if received > limit:
                    raise HTTPException(status_code=413, detail="request body too large")
            return message

        await self.app(scope, limited_receive, send)


class _RawBodyReader:
    """``request.stream()`` 的 ``read(n)`` 适配层，给先鉴权后读体的上传端点用。"""

    def __init__(self, request: Request) -> None:
        self._stream = request.stream()
        self._buf = bytearray()

    async def read(self, n: int) -> bytes:
        while len(self._buf) < n:
            try:
                chunk = await self._stream.__anext__()
            except StopAsyncIteration:
                break
            if chunk:
                self._buf.extend(chunk)
        take = min(n, len(self._buf))
        out = bytes(self._buf[:take])
        del self._buf[:take]
        return out



class PersonalUsageBody(BaseModel):
    model_config = {"extra": "forbid"}
    days: int = Field(ge=1, le=280, strict=True)


class PersonalUsageTasksBody(BaseModel):
    model_config = {"extra": "forbid"}
    start_date: str = Field(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
    end_date: str = Field(pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")


class PersonalUsageTaskTotalsBody(PersonalUsageTasksBody):
    session_ids: list[Annotated[str, Field(min_length=1, max_length=64, pattern=r"^\S+$")]] = Field(min_length=1, max_length=100)


class NodeUsageBody(BaseModel):
    model_config = {"extra": "forbid"}
    view: str = Field(pattern="^(quota|history)$")
    start_date: str | None = Field(default=None, max_length=10)
    end_date: str | None = Field(default=None, max_length=10)


def create_control_plane_app(settings: Settings) -> FastAPI:
    from awb_cp.service import ControlPlaneError, ControlPlaneService, call_nodes, operator_identifier
    from awb_cp.control_store import (
        AuthenticationError,
        ConflictError,
        ControlStore,
        ControlStoreError,
        NotFoundError,
        SessionRevokedError,
        UserDisabledError,
        iso_utc,
    )
    from awb_common.node_tokens import NodeTokenSigner, load_or_create_private_key
    from awb_common.engine import ENGINE_CLAUDE, ENGINE_CODEX, VALID_ENGINES
    from awb_cp.model_catalog import (
        ModelCatalogSnapshotManager,
        catalog_read_is_authoritative,
        infer_catalog_engine,
        infer_catalog_mode,
    )
    from awb_cp.client_release import (
        ClientReleaseError,
        ClientReleaseService,
        content_type,
        json_etag,
        parse_single_range,
    )
    from awb_cp.node_upgrade import NodeUpgradeError, NodeUpgradeService

    key_path = getattr(settings, "control_signing_key_path", None)
    if key_path is None:
        raise RuntimeError("control_signing_key_path is required")
    from awb_common import objectstore
    from awb_common.admin import client_logs

    objects = objectstore.connect(settings)
    objectstore.set_default(objects)
    store = ControlStore(settings.control_mysql_config())
    admin_events = AdminEvents()
    store.bind_admin_events(admin_events)
    signer = NodeTokenSigner(load_or_create_private_key(key_path))
    public_key_path = getattr(settings, "control_signing_public_key_path", None)
    if public_key_path is not None:
        public_key_path = Path(public_key_path)
        public_key_path.parent.mkdir(parents=True, exist_ok=True)
        public_key_path.write_text(signer.public_key_pem, encoding="utf-8")
        try:
            public_key_path.chmod(0o644)
        except OSError:
            pass
    service = ControlPlaneService(
        store,
        signer,
        settings,
        node_access_ttl_seconds=settings.node_access_token_ttl_sec,
        node_admin_ttl_seconds=settings.node_admin_token_ttl_sec,
        migration_transport=None,  # 下面 _HttpMigrationTransport 建好后回填
    )
    service.migrate_stored_runtime_config()
    service.runtime_config()
    interrupted = store.recover_interrupted_migrations()
    if interrupted:
        logging.getLogger("awb.cp.migration").warning(
            "closed %d migration(s) interrupted by control-plane restart", interrupted
        )
    bootstrap_raw = os.environ.get("AWB_BOOTSTRAP_NODES_JSON", "").strip()
    if bootstrap_raw:
        try:
            bootstrap_nodes = json_codec.loads(bootstrap_raw)
            if not isinstance(bootstrap_nodes, list):
                raise ValueError("bootstrap nodes must be an array")
            for item in bootstrap_nodes:
                if not isinstance(item, dict):
                    raise ValueError("bootstrap node must be an object")
                service.bootstrap_node(
                    node_id=str(item.get("node_id") or ""),
                    name=str(item.get("name") or ""),
                    public_url=str(item.get("public_url") or ""),
                    credential=str(item.get("credential") or ""),
                )
        except (ValueError, TypeError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"invalid AWB_BOOTSTRAP_NODES_JSON: {exc}") from exc
    client_releases = ClientReleaseService(
        store,
        objects,
        max_upload_bytes=500 * 1024 * 1024,
    )
    node_upgrades = NodeUpgradeService(store, objects)
    from awb_cp import legacy_migration

    legacy_migration.run(settings.data_dir, store, objects, client_releases, node_upgrades)
    app = FastAPI(title="Beatrice Control Plane", version="0.1.0")
    app.add_middleware(_BodySizeLimit)
    app.add_middleware(_GzipJson)
    app.state.role = "control-plane"
    app.state.settings = settings
    app.state.control_store = store
    app.state.admin_events = admin_events
    app.state.control_plane = service
    app.state.client_releases = client_releases

    def _result(call: Any) -> Any:
        try:
            return {"result": call()}
        except (SessionRevokedError, UserDisabledError) as e:
            return JSONResponse(status_code=401, content={"error": str(e), "code": e.code})
        except AuthenticationError as e:
            return JSONResponse(status_code=401, content={"error": str(e), "code": "auth_invalid"})
        except NotFoundError as e:
            return JSONResponse(status_code=404, content={"error": str(e), "code": e.code})
        except ConflictError as e:
            return JSONResponse(status_code=409, content={"error": str(e), "code": e.code})
        except (ClientReleaseError, NodeUpgradeError) as e:
            return JSONResponse(status_code=e.status, content={"error": e.message, "code": e.code})
        except client_logs.ClientLogError as e:
            return JSONResponse(status_code=400, content={"error": e.message, "code": e.code})
        except ControlStoreError as e:
            return JSONResponse(status_code=400, content={"error": str(e), "code": e.code})
        except ControlPlaneError as e:
            return JSONResponse(status_code=400, content={"error": str(e), "code": e.code})
        except TeamError as e:
            return error_response(e)
        except DataError as e:
            # 兜底：值超出列长度等，库拒收时回 400 而不是 500（各入口本该先校验，漏了也别让管理端看到 500）
            log.warning("control rpc rejected by database: %s", e.orig if hasattr(e, "orig") else e)
            return JSONResponse(status_code=400, content={"error": "value is too long or out of range",
                                                          "code": "value_out_of_range"})

    from awb_cp.solo_webhooks import mount_solo_webhooks

    mount_solo_webhooks(app, service, _result, _bearer)

    def _tctx() -> Any:
        return app.state.team  # mount_team 在 create_app 末尾挂上，请求到来时早已就绪

    def _annotated(result: dict[str, Any]) -> dict[str, Any]:
        """账号视图追加团队信息（数字员工 / 真人的空间归属）。"""
        for key in ("operator", "user"):
            view = result.get(key)
            if isinstance(view, dict) and "kind" in view:
                return {**result, key: team_admin.annotate_operators(_tctx(), [view])[0]}
        return result

    def _require_admin(authorization: str | None) -> None:
        from awb_common.auth import secrets_equal

        if not secrets_equal(_bearer(authorization), settings.admin_token):
            raise HTTPException(status_code=401, detail={"error": "admin token required", "code": "auth_admin_required"})

    @app.get("/admin/events")
    async def admin_event_stream(request: Request, authorization: str | None = Header(default=None)) -> Any:
        return admin_events.response(request, _require_admin, authorization)

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"status": "ok", "service": "awb-control-plane", "role": "control-plane"}

    @app.get("/ready")
    def ready() -> Response:
        ready_now, dependencies = _control_plane_readiness(
            service, Path(key_path), public_key_path, objects
        )
        return JSONResponse(
            status_code=200 if ready_now else 503,
            content={
                "status": "ready" if ready_now else "not_ready",
                "service": "awb-control-plane",
                "role": "control-plane",
                "dependencies": dependencies,
            },
        )

    @app.post("/auth/login")
    def login(body: LoginBody) -> Any:
        return _result(lambda: service.password_login(username=body.username, password=body.password))

    @app.post("/auth/node-token")
    def refresh_node_token(authorization: str | None = Header(default=None)) -> Any:
        """用手里那枚节点票换一枚新的；登录与续期走同一条。

        路径名沿用 ``/auth/node-token``：历史上它是「拿 control token 换 node token」，
        现在客户端只持有这一枚票，换的还是它。
        """
        return _result(lambda: service.refresh_node_token(_bearer(authorization)))

    @app.post("/me/usage-history")
    def personal_usage_history(body: PersonalUsageBody, authorization: str | None = Header(default=None)) -> Any:
        from awb_cp.personal_usage import authenticated_user, usage_history

        def read() -> Any:
            user = authenticated_user(service, _bearer(authorization))
            return usage_history(service, user, body.days,
                lambda nid, uid, days: _node_admin_call(nid, "user_usage_history",
                    {"user_id": uid, "days": days}, timeout=AGGREGATE_TIMEOUT))
        return _result(read)

    @app.post("/me/usage-task-ranking")
    def personal_usage_tasks(body: PersonalUsageTasksBody, authorization: str | None = Header(default=None)) -> Any:
        from awb_common.store.usage import parse_usage_task_range
        from awb_cp.personal_usage import authenticated_user, usage_task_ranking

        def read() -> Any:
            user = authenticated_user(service, _bearer(authorization))
            try:
                start, end = parse_usage_task_range(body.start_date, body.end_date)
            except ValueError as error:
                raise HTTPException(status_code=422, detail=str(error)) from error
            return usage_task_ranking(
                service, user, start, end,
                lambda nid, uid, a, b: _node_admin_call(nid, "user_usage_task_totals",
                    {"user_id": uid, "start_date": a, "end_date": b}, timeout=AGGREGATE_TIMEOUT),
                lambda nid, uid, ids: _node_admin_call(nid, "user_usage_task_metadata",
                    {"user_id": uid, "session_ids": ids}, timeout=10.0),
            )
        return _result(read)

    @app.post("/me/usage-task-totals")
    def personal_usage_task_totals(body: PersonalUsageTaskTotalsBody, authorization: str | None = Header(default=None)) -> Any:
        from awb_common.store.usage import parse_usage_task_range
        from awb_cp.personal_usage import authenticated_user, usage_task_totals

        def read() -> Any:
            user = authenticated_user(service, _bearer(authorization))
            try:
                start, end = parse_usage_task_range(body.start_date, body.end_date)
            except ValueError as error:
                raise HTTPException(status_code=422, detail=str(error)) from error
            return usage_task_totals(
                service, user, body.session_ids, start, end,
                lambda nid, uid, a, b: _node_admin_call(nid, "user_usage_task_totals",
                    {"user_id": uid, "start_date": a, "end_date": b, "session_ids": body.session_ids},
                    timeout=5.0),
            )
        return _result(read)

    @app.get("/me/node-usage/access")
    def node_usage_access(authorization: str | None = Header(default=None)) -> Any:
        from awb_cp.personal_usage import authenticated_user
        from awb_cp.node_usage import access
        return _result(lambda: access(service, authenticated_user(service, _bearer(authorization))))

    @app.post("/me/node-usage")
    def node_usage_read(body: NodeUsageBody, authorization: str | None = Header(default=None)) -> Any:
        from awb_cp.personal_usage import authenticated_user
        from awb_cp.node_usage import read
        return _result(lambda: read(service, authenticated_user(service, _bearer(authorization)),
            body.model_dump(), lambda nid, method, params: _node_admin_call(nid, method, params, timeout=AGGREGATE_TIMEOUT),
            include_avatars=True))

    @app.post("/auth/logout")
    def logout(authorization: str | None = Header(default=None)) -> Any:
        return _result(lambda: service.logout(_bearer(authorization)))

    def _node_metadata(body: NodeBody) -> dict[str, Any] | None:
        metadata = dict(body.metadata or {})
        if body.management_url:
            metadata["management_url"] = body.management_url.rstrip("/")
        if body.resources is not None:
            metadata["resources"] = body.resources
        return metadata or None

    def _node_sync(body: NodeBody, result: dict[str, Any]) -> dict[str, Any]:
        """配置同步对账。**只在节点真的有记录时才做。**

        未批准的节点没有 nodes 行，``record_node_config_sync`` 会撞 NotFoundError。
        自注册路径下这不是异常状态，是常态——第一次报到起、到管理员批准为止的每一个
        心跳周期都走这里。
        """
        node = result.get("node")
        if not node:
            return {}
        synced = service.record_node_config_sync(
            node_id=body.node_id,
            reported_revision=body.config_revision,
            status=body.config_sync_status,
            error=body.config_sync_error,
        )
        config = synced["config_sync"]
        metadata = body.metadata or {}
        boot_id = metadata.get("deployment_boot_id")
        if isinstance(boot_id, str) and re.fullmatch(r"[a-f0-9]{32}", boot_id):
            ready = (metadata.get("deployment_ready") is True
                     and config["applied_revision"] == config["desired_revision"]
                     and config["status"] == "applied")
            admin_events.publish_revision("node-deployment-ready", body.node_id, f"{boot_id}:{ready}")
        if config["applied_revision"] == config["desired_revision"] and config["status"] == "applied" and (
            node.get("applied_config_revision") != config["applied_revision"]
            or node.get("config_sync_status") != "applied"
        ):
            # 配额默认值跟运行配置一起下发；等节点确认应用后再让客户端查询。
            users = [
                str(user["user_id"]) for user in result.get("user_projections", [])
                if user.get("active") and user.get("kind") == "human"
            ]
            _quota_changed(users, {body.node_id})
            _notify_model_catalog_changed(users)
        return synced

    def _mark_node_alive(node_id: str) -> None:
        # 最后一条心跳之后没有写入。截止时间到达也要更新在线显示。
        if admin_events.expire("nodes", node_id, settings.node_offline_after_sec + 0.1):
            admin_events.publish(("nodes", node_id))

    @app.post("/node/register")
    def node_register(
        request: Request,
        body: NodeBody,
        authorization: str | None = Header(default=None),
    ) -> Any:
        def register() -> dict[str, Any]:
            result = service.register_node(
                node_id=body.node_id,
                credential=_bearer(authorization),
                name=body.name,
                public_url=body.public_url,
                management_url=body.management_url,
                server_version=body.server_version,
                metadata=_node_metadata(body),
                source_ip=request.client.host if request.client else None,
            )
            result.update(_node_sync(body, result))
            if result.get("node"):
                _mark_node_alive(body.node_id)
                if body.resources is not None and space.has_threshold_rules:
                    team_ctx.jobs.wake("space-cleanup-thresholds", key=body.node_id)
            return result

        return _result(register)

    @app.post("/node/heartbeat")
    def node_heartbeat(body: NodeBody, authorization: str | None = Header(default=None)) -> Any:
        def heartbeat() -> dict[str, Any]:
            result = service.heartbeat_node(
                node_id=body.node_id,
                credential=_bearer(authorization),
                server_version=body.server_version,
                metadata=_node_metadata(body),
            )
            result.update(_node_sync(body, result))
            if result.get("node"):
                _mark_node_alive(body.node_id)
                if body.resources is not None and space.has_threshold_rules:
                    team_ctx.jobs.wake("space-cleanup-thresholds", key=body.node_id)
                revision = (body.metadata or {}).get("compliance_revision")
                if isinstance(revision, str) and re.fullmatch(r"[a-f0-9]{32}", revision):
                    admin_events.publish_revision("compliance", body.node_id, revision)
            return result

        return _result(heartbeat)

    @app.post("/node/compliance-changed")
    def node_compliance_changed(body: NodeComplianceBody, authorization: str | None = Header(default=None)) -> Any:
        def changed() -> dict[str, bool]:
            service._require_node_credential(body.node_id, _bearer(authorization))
            admin_events.publish_revision("compliance", body.node_id, body.revision)
            return {"ok": True}

        return _result(changed)

    @app.post("/node/client-logs")
    def node_client_logs(body: NodeClientLogBody, authorization: str | None = Header(default=None)) -> Any:
        """执行节点转来的客户端日志上报（节点没有对象存储凭证，只有控制面写）。"""

        def store_one() -> dict[str, Any]:
            service._require_node_credential(body.node_id, _bearer(authorization))
            stored = client_logs.store_batch(objects, body.operator, body.params)
            admin_events.publish(("client-logs", None))
            return {"uploadCode": stored.upload_code, "records": stored.records, "day": stored.day}

        return _result(store_one)

    def _push_user_projection(
        node_id: str, user: dict[str, Any], *, timeout: float = 45
    ) -> dict[str, Any] | None:
        # 账号正从这个节点迁走：登出、改密之类顺带的推送不能把它重新挂回源节点，
        # 否则客户端会重连回去接着写，那些写入翻完归属就丢了。
        if user.get("id") in store.users_migrating_off(node_id):
            return {"ok": True, "skipped": "user_migrating"}
        try:
            return _node_admin_call(
                node_id,
                "user_projection_upsert",
                service.projection_payload(user),
                timeout=timeout,
            )
        except ControlPlaneError as error:
            return {"ok": False, "error": str(error), "code": "projection_push_failed"}

    # 吊销推送挂在登出 / 改密请求上同步跑；节点卡住时别把这些请求拖满 45 秒，
    # 推不到有心跳兜底。
    service.push_projection = lambda node_id, user: _push_user_projection(node_id, user, timeout=10)

    def _update_operator(params: dict[str, Any]) -> dict[str, Any]:
        current = service.operator_view(operator_identifier(params))
        requested_username = params.get("username")
        if requested_username is not None and str(requested_username).strip() != current["username"]:
            raise ControlPlaneError("username cannot be changed")
        result = service.update_user(
            current["id"],
            username=params.get("username"),
            display_name=params.get("display_name"),
            password=params.get("password"),
            active=params.get("active"),
            node_id=params.get("home_node_id") or params.get("node_id"),
        )
        return _annotated(
            {"operator": service.operator_view(result["user"]["id"]), "warnings": result.get("warnings", [])}
        )

    def _reset_password(params: dict[str, Any]) -> dict[str, Any]:
        import secrets

        current = service.operator_view(operator_identifier(params))
        team_admin.refuse_ai(_tctx(), current)
        service.refuse_if_ldap_bound(current["id"])
        password = secrets.token_urlsafe(12)
        service.update_user(current["id"], password=password)
        return {"operator": current["username"], "password": password, "initial_password": password}

    def _set_active(params: dict[str, Any]) -> dict[str, Any]:
        current = service.operator_view(operator_identifier(params))
        if current.get("kind") == "ai":
            return {**_ai_lifecycle(current, params, "active" if params.get("active") else "suspended"),
                    "warnings": []}
        result = service.update_user(current["id"], active=bool(params.get("active")))
        return _annotated(
            {"operator": service.operator_view(result["user"]["id"]), "warnings": result.get("warnings", [])}
        )

    def _lifecycle(identifier: str, lifecycle: str, params: dict[str, Any]) -> dict[str, Any]:
        return service.set_operator_lifecycle(
            identifier,
            lifecycle,
            reason=params.get("reason"),
            notify_node=lambda node_params: _operator_node_call(node_params, "user_lifecycle_set"),
        )

    def _ai_lifecycle(current: dict[str, Any], params: dict[str, Any], lifecycle: str) -> dict[str, Any]:
        """数字员工的状态以团队侧为准：停用 / 归档 = 团队归档（取消运行），恢复 = 团队恢复。"""
        team_admin.set_ai_archived(_tctx(), current["id"], archived=lifecycle != "active")
        if lifecycle == "active" and not current.get("active"):
            return _annotated(_lifecycle(current["id"], "active", params))  # 旧数据里 users 行被停用过
        return _annotated({"operator": service.operator_view(current["id"]), "node": None})

    def _set_lifecycle(params: dict[str, Any], lifecycle: str) -> dict[str, Any]:
        current = service.operator_view(operator_identifier(params))
        if current.get("kind") == "ai":
            return _ai_lifecycle(current, params, lifecycle)
        return _annotated(_lifecycle(current["id"], lifecycle, params))

    def _operator_get(params: dict[str, Any]) -> dict[str, Any]:
        view = service.operator_view(operator_identifier(params))
        shown = team_admin.annotate_operators(_tctx(), [view], hide_deleted=True)
        if not shown:
            raise NotFoundError(f"user not found: {view['id']}")
        return shown[0]

    def _assign(params: dict[str, Any]) -> dict[str, Any]:
        team_admin.refuse_while_busy(_tctx(), service.operator_view(operator_identifier(params)))
        return _annotated(
            service.assign_operator(
                params,
                _push_user_projection,
                lambda node_id, user_id: _node_admin_call(node_id, "user_runtime_stop", {"user_id": user_id}),
            )
        )

    def _migrate(params: dict[str, Any]) -> dict[str, Any]:
        team_admin.refuse_while_busy(_tctx(), service.operator_view(operator_identifier(params)))
        return service.start_operator_migration(params)

    def _team_rpc(fn: Any, *keys: str) -> Any:
        def call(params: dict[str, Any]) -> Any:
            values = [str(params.get(key) or "").strip() for key in keys]
            missing = [key for key, value in zip(keys, values) if not value]
            if missing:
                raise ControlPlaneError(f"{', '.join(missing)} is required")
            return fn(_tctx(), *values)

        return call

    #: 报表类节点调用的超时。这几条要在节点上扫 turns 全表做多次 COUNT(DISTINCT)，
    #: 耗时随累计用量线性涨：36 万条 turns 时，拉满窗口的用量总览已经要 7 秒多。
    #: 用默认的 10 秒会把「查询没出错、只是慢」判成节点不可用，管理端显示成一台
    #: 离线节点——排查方向直接被带偏。
    AGGREGATE_TIMEOUT = 45.0
    #: 档位探测要逐模型逐档真打上游，远慢于普通模型操作；给足时间等节点跑完。
    EFFORT_PROBE_TIMEOUT = 300.0
    #: 删号 / 清孤儿账号要在节点上删掉整棵账号目录，GB 级工作区要几分钟。
    TREE_DELETE_TIMEOUT = 600.0
    from awb_cp.operator_migration import (
        COMMIT_TIMEOUT,
        SIZE_TIMEOUT,
        STALL_TIMEOUT,
        STATUS_TIMEOUT,
        STOP_TIMEOUT,
    )


    def _node_admin_call(
        node_id: str,
        method: str,
        params: dict[str, Any],
        *,
        timeout: float = 10,
    ) -> Any:
        node_id = str(node_id or "").strip()
        if not node_id:
            raise ControlPlaneError("node_id is required")
        node = service.get_node(node_id)
        token, _ = signer.issue_admin_token(
            node_id=node_id,
            ttl_seconds=int(service.node_admin_ttl_seconds),
        )
        metadata = node.get("metadata") or {}
        management_url = str(metadata.get("management_url") or node["public_url"]).rstrip("/")
        request = urllib.request.Request(
            f"{management_url}/internal/admin",
            data=json_codec.dump_bytes({"method": method, "params": params}),
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        try:
            with _NODE_DIRECT_OPENER.open(request, timeout=timeout) as response:
                payload = json_codec.loads(response.read() or b"{}")
        except urllib.error.HTTPError as exc:
            code = None
            try:
                failure = json_codec.loads(exc.read() or b"{}")
                detail = str(failure.get("error") or "")
                code = failure.get("code")
            except Exception:  # noqa: BLE001
                detail = ""
            if method == "team_ssh_host_test" and code == "host_key_unverified":
                from awb_cp.team.core import TeamError

                raise TeamError(detail or "SSH host key verification failed", code, status=502) from exc
            raise ControlPlaneError(f"execution node returned HTTP {exc.code}" + (f": {detail}" if detail else "")) from exc
        except urllib.error.URLError as exc:
            raise ControlPlaneError(f"execution node unavailable: {exc.reason}") from exc
        except TimeoutError as exc:
            raise ControlPlaneError(f"execution node timed out on {method} after {timeout:g}s") from exc
        if not isinstance(payload, dict):
            raise ControlPlaneError("execution node returned invalid JSON")
        if payload.get("error"):
            raise ControlPlaneError(str(payload["error"]))
        return payload.get("result", payload)

    def _node_transfer_url(node_id: str, path: str, **query: Any) -> str:
        node = service.get_node(node_id)
        if node is None:
            raise ControlPlaneError(f"node not found: {node_id}")
        metadata = node.get("metadata") or {}
        management_url = str(metadata.get("management_url") or node["public_url"]).rstrip("/")
        return f"{management_url}{path}?{urlencode(query)}"

    def _node_transfer_open(node_id: str, path: str, *, body: Any = None, **query: Any) -> Any:
        """开一条到节点迁移通道的流式请求，返回响应对象（调用方负责关）。

        ``body`` 是可读对象时按 chunked 边读边发，控制面不落盘也不整块进内存。
        超时是单次读写的空闲上限，不是整体上限：几十 GB 照样能跑完。
        """
        token, _ = signer.issue_admin_token(
            node_id=node_id, ttl_seconds=int(service.node_admin_ttl_seconds)
        )
        request = urllib.request.Request(
            _node_transfer_url(node_id, path, **query),
            data=body,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/octet-stream",
            },
            method="POST" if body is not None else "GET",
        )
        try:
            return _NODE_TRANSFER_OPENER.open(request, timeout=STALL_TIMEOUT)
        except urllib.error.HTTPError as exc:
            try:
                detail = str(json_codec.loads(exc.read(64 * 1024) or b"{}").get("error") or "")
            except Exception:  # noqa: BLE001
                detail = ""
            raise ControlPlaneError(
                f"{path} on node HTTP {exc.code}" + (f": {detail}" if detail else "")
            ) from exc
        except urllib.error.URLError as exc:
            raise ControlPlaneError(f"{path} on node failed: {exc.reason}") from exc
        except OSError as exc:  # 发送断了、读响应时节点也没回包
            raise ControlPlaneError(f"{path} on node failed: {exc}") from exc

    def _node_transfer_json(node_id: str, path: str, *, body: Any = None, **query: Any) -> dict[str, Any]:
        with _node_transfer_open(node_id, path, body=body, **query) as response:
            payload = json_codec.loads(response.read(1024 * 1024) or b"{}")
        if not isinstance(payload, dict) or payload.get("error"):
            raise ControlPlaneError(str((payload or {}).get("error") or "invalid node response"))
        return payload.get("result", payload)

    class _HttpMigrationTransport:
        """编排（operator_migration）需要的节点通信，走 HTTP + admin token。

        普通 RPC 复用 ``_node_admin_call``；一轮同步走节点侧的流式路由
        （``/internal/admin/transfer/*``），控制面在两个节点之间边收边转。
        """

        def node_status(self, node_id: str) -> dict[str, Any]:
            return _node_admin_call(node_id, "node_status", {}, timeout=STATUS_TIMEOUT)

        def user_data_size(self, node_id: str, user_id: str) -> dict[str, Any]:
            return _node_admin_call(
                node_id, "user_data_size", {"user_id": user_id}, timeout=SIZE_TIMEOUT
            )

        def evict_source(self, node_id: str, user_id: str) -> Any:
            return _node_admin_call(
                node_id, "user_projection_remove", {"user_id": user_id}, timeout=STOP_TIMEOUT
            )

        def push_projection(self, node_id: str, user: dict[str, Any]) -> Any:
            # 迁移重试时目标可能留有整棵目录，供给修复与落位使用相同时间预算。
            return _push_user_projection(node_id, user, timeout=COMMIT_TIMEOUT)

        def sync_round(
            self,
            source_node_id: str,
            target_node_id: str,
            user_id: str,
            *,
            with_rows: bool,
            on_plan: Any,
            on_progress: Any,
        ) -> dict[str, Any]:
            # 源清单直接当目标 plan 的请求体；目标收完整份清单才回包，不会互相卡住。
            with _node_transfer_open(source_node_id, "/internal/admin/transfer/manifest", user_id=user_id) as manifest:
                plan = _node_transfer_json(
                    target_node_id, "/internal/admin/transfer/plan", body=manifest, user_id=user_id
                )
            on_plan(plan)
            with _node_transfer_open(target_node_id, "/internal/admin/transfer/need", user_id=user_id) as need:
                with _node_transfer_open(
                    source_node_id,
                    "/internal/admin/transfer/export",
                    body=need,
                    user_id=user_id,
                    rows="true" if with_rows else "false",
                ) as content:
                    stage = _node_transfer_json(
                        target_node_id,
                        "/internal/admin/transfer/stage",
                        body=_ProgressReader(content, on_progress),
                        user_id=user_id,
                    )
            return {"plan": plan, "stage": stage}

        def commit(self, node_id: str, user_id: str) -> dict[str, Any]:
            return _node_admin_call(
                node_id, "user_data_commit", {"user_id": user_id}, timeout=COMMIT_TIMEOUT
            )

        def clear_staging(self, node_id: str, user_id: str) -> Any:
            return _node_admin_call(
                node_id, "user_data_staging_clear", {"user_id": user_id}, timeout=STOP_TIMEOUT
            )

        def clear_user_data(self, node_id: str, user_id: str) -> Any:
            return _node_admin_call(
                node_id,
                "user_data_cleanup",
                {"user_id": user_id, "scopes": ["runtime", "ledger", "files"]},
                timeout=COMMIT_TIMEOUT,
            )

        def remove_user(self, node_id: str, user_id: str) -> Any:
            return _node_admin_call(
                node_id,
                "user_data_cleanup",
                {"user_id": user_id, "scopes": ["account"]},
                timeout=COMMIT_TIMEOUT,
            )

    # 迁移编排只认 MigrationTransport 协议；HTTP 实现建好即回填，测试可换成假的。
    service.migration_transport = _HttpMigrationTransport()

    def _online_node_awaiting_config(desired: int) -> bool:
        """有在线节点刚被下发当前 revision、还没回报 —— 值得等它。

        只看在线节点：离线 / 禁用的节点就算 desired_config_revision 已是当前 revision
        也不会自己好，等下去只是白等。只认 ``pending``（含还没上报过的空状态）：
        已经 ``failed`` 的节点不会因为多等一会儿就变好，该立刻放行去报错。
        """
        for node in service.list_nodes_with_user_counts():
            if node.get("status") != "online":
                continue
            if int(node.get("desired_config_revision") or 0) != desired:
                continue
            status = str(node.get("config_sync_status") or "")
            if status not in ("", "pending"):
                continue
            return True
        return False

    def _runtime_applied_model_nodes() -> list[dict[str, Any]]:
        deadline = time.monotonic() + _model_catalog_apply_wait_sec(settings)
        eligible: list[dict[str, Any]] = []
        while True:
            seen = admin_events.version("nodes")
            desired = int(service.runtime_config()["revision"])
            eligible = []
            for node in service.list_nodes_with_user_counts():
                if node.get("status") == "disabled":
                    continue
                if str(node.get("config_sync_status") or "") != "applied":
                    continue
                if int(node.get("applied_config_revision") or 0) != desired:
                    continue
                eligible.append(node)
            if eligible or not _online_node_awaiting_config(desired):
                break
            if time.monotonic() >= deadline:
                break
            admin_events.wait("nodes", seen, max(0.0, deadline - time.monotonic()))
        return sorted(
            eligible,
            key=lambda node: (node.get("status") != "online", str(node.get("id") or "")),
        )

    def _fetch_engine_model_catalog_snapshot(engine: str) -> tuple[Any, str]:
        failures: list[str] = []
        nodes = _runtime_applied_model_nodes()
        if not nodes:
            raise ControlPlaneError(
                "no execution node has applied the current runtime config for model catalog refresh"
            )
        params = {} if engine == ENGINE_CLAUDE else {"engine": engine}
        expected_mode = _catalog_mode_for(engine)
        for node in nodes:
            node_id = str(node.get("id") or "")
            try:
                result = _node_admin_call(node_id, "model_catalog_refresh", params)
                catalog = result.get("catalog", result) if isinstance(result, dict) else result
            except ControlPlaneError as error:
                failures.append(f"{node_id}: {error}")
                continue

            if not catalog_read_is_authoritative(catalog):
                source = (
                    str(catalog.get("source") or "unknown")
                    if isinstance(catalog, dict)
                    else "invalid"
                )
                reason = (
                    str(catalog.get("error") or source)
                    if isinstance(catalog, dict)
                    else "invalid catalog"
                )
                failures.append(f"{node_id}: degraded catalog ({source}): {reason}")
                continue

            fetched_mode = infer_catalog_mode(catalog)
            if fetched_mode != expected_mode:
                failures.append(
                    f"{node_id}: catalog auth_mode={fetched_mode or 'unknown'}, "
                    f"expected {expected_mode}"
                )
                continue

            fetched_engine = infer_catalog_engine(catalog)
            if fetched_engine is not None and fetched_engine != engine:
                failures.append(
                    f"{node_id}: catalog engine={fetched_engine}, expected {engine}"
                )
                continue

            return catalog, node_id

        engine_name = "codex " if engine == ENGINE_CODEX else ""
        raise ControlPlaneError(
            f"no execution node returned an authoritative {engine_name}model catalog"
            + (": " + "; ".join(failures) if failures else "")
        )

    def _fetch_model_catalog_snapshot() -> tuple[Any, str]:
        return _fetch_engine_model_catalog_snapshot(ENGINE_CLAUDE)

    def _fetch_codex_model_catalog_snapshot() -> tuple[Any, str]:
        return _fetch_engine_model_catalog_snapshot(ENGINE_CODEX)

    def _catalog_mode_for(engine: str) -> str:
        """这个引擎在 runtime.config 里的认证模式（分桶用）。

        auth_mode 是 Claude 那一份，codex_auth_mode 是 Codex 那一份 —— 两个引擎可以
        不同，所以快照按「这个引擎自己的模式」分桶，不能共用一个值。
        """
        settings_obj = service.runtime_config()["settings"] or {}
        key = "auth_mode" if engine == ENGINE_CLAUDE else "codex_auth_mode"
        return str(settings_obj.get(key) or "gateway")

    model_catalog_snapshots = ModelCatalogSnapshotManager(
        store,
        _fetch_model_catalog_snapshot,
        current_mode=lambda: _catalog_mode_for(ENGINE_CLAUDE),
        on_changed=lambda: admin_events.publish(("model-catalog", ENGINE_CLAUDE)),
    )
    # 独立实例、独立桶(见 model_catalog.py 顶部 ENGINE_* 注释)——两个引擎同时跑,
    # 一份 codex 目录刷新绝不能覆盖 Claude 那份,反之亦然。
    codex_model_catalog_snapshots = ModelCatalogSnapshotManager(
        store,
        _fetch_codex_model_catalog_snapshot,
        current_mode=lambda: _catalog_mode_for(ENGINE_CODEX),
        engine=ENGINE_CODEX,
        on_changed=lambda: admin_events.publish(("model-catalog", ENGINE_CODEX)),
    )
    app.state.model_catalog_snapshots = model_catalog_snapshots
    app.state.codex_model_catalog_snapshots = codex_model_catalog_snapshots

    def _node_proxy(method: str, *, timeout: float = 10):
        return lambda params: _node_admin_call(
            str(params.get("node_id") or ""),
            method,
            {key: value for key, value in params.items() if key != "node_id"},
            timeout=timeout,
        )

    def _node_session_list(params: dict[str, Any]) -> Any:
        """节点会话行的 ``operator`` 是 CP 的 user_id，给管理端补上用户名。"""
        result = _node_proxy("session_list")(params)
        if isinstance(result, dict) and isinstance(result.get("sessions"), list):
            names = {str(u["id"]): str(u["username"]) for u in service.store.list_users()}
            for row in result["sessions"]:
                if isinstance(row, dict) and str(row.get("operator") or "") in names:
                    row["operator_name"] = names[str(row["operator"])]
        return result

    def _node_no_params_proxy(method: str):
        def call(params: dict[str, Any]) -> Any:
            extra = set(params) - {"node_id"}
            if extra:
                raise ControlPlaneError(f"{method} accepts only node_id")
            return _node_admin_call(str(params.get("node_id") or ""), method, {})
        return call

    #: 心跳快照的陈旧容忍度。心跳默认 15s 一轮，30s = 连漏两拍；再旧就该告诉管理端
    #: 「这是上一份快照」，而不是装成实时数据。
    HEARTBEAT_SNAPSHOT_STALE_SEC = 30.0

    def _runtime_runtime_snapshot(params: dict[str, Any]) -> dict[str, Any]:
        """资源页快照（C5，冻结决策）。

        自动刷新只读 CP 已接收的**心跳快照**（节点每次心跳都把一份 ``resources``
        存进 nodes 行）——不产生任何节点 RPC。快照超过 30 秒陈旧时照读，但标
        ``stale``，绝不回退成自动 probe；只有 ``refresh=True``（管理端「立即采集」
        按钮）才直打节点完整 probe。
        """
        node_id = str(params.get("node_id") or "")
        refresh = bool(params.get("refresh"))
        if refresh:
            result = _node_admin_call(
                node_id, "resource_snapshot", {"refresh": True}, timeout=STATUS_TIMEOUT
            )
            if isinstance(result, dict):
                result.setdefault("stale", False)
                result["snapshot_source"] = "node_probe"
            return result
        node = service.get_node(node_id)
        metadata = node.get("metadata") or {}
        resources = metadata.get("resources")
        if not isinstance(resources, dict):
            # 节点还没报过心跳：给一份带 stale 的空壳，让前端明确显示「暂无快照」。
            return {"operators": [], "system": {}, "stale": True, "snapshot_source": "heartbeat"}
        collected_at = str(resources.get("cached_at") or "")
        stale = True
        if collected_at:
            try:
                age = (
                    datetime.now(timezone.utc)
                    - datetime.fromisoformat(collected_at.replace("Z", "+00:00"))
                ).total_seconds()
                stale = age > HEARTBEAT_SNAPSHOT_STALE_SEC
            except ValueError:
                stale = True
        return {
            **resources,
            "stale": stale,
            "snapshot_source": "heartbeat",
            "node_last_heartbeat_at": node.get("last_heartbeat_at"),
        }

    def _operator_node_call(params: dict[str, Any], method: str) -> Any:
        current = service.operator_view(operator_identifier(params))
        node_id = str(current.get("home_node_id") or "")
        if not node_id:
            raise ControlPlaneError("user has no assigned execution node")
        identifier_key = next(
            (key for key in ("user_id", "id", "name") if params.get(key)),
            None,
        )
        node_params = {
            key: value
            for key, value in params.items()
            if key not in {"node_id", "home_node_id", "username", "operator", identifier_key}
        }
        node_params["user_id"] = current["id"]
        if method == "user_workspace_create":
            team_admin.refuse_ai(_tctx(), current)
        elif method == "user_runtime_stop":
            team_admin.cancel_runs(_tctx(), current)  # 先取消团队运行，免得停掉运行时后又被重新拉起
        result = _node_admin_call(node_id, method, node_params)
        if method == "user_quota_set":
            _quota_changed([current["id"]], {node_id})
        return result

    def _quota_changed(user_ids: list[str], node_ids: set[str]) -> None:
        if not user_ids:
            return
        from awb_cp.node_usage import access, leader_key

        ctx = _tctx()
        changes = [{"type": "personal_quota:changed", "user_id": user_id} for user_id in user_ids]
        for node_id in node_ids:
            leader = store.get_platform_setting(leader_key(node_id))
            if isinstance(leader, str):
                grant = access(service, {"id": leader})
                if grant["allowed"] and grant["node"]["id"] == node_id:
                    changes.append({"type": "node_usage:changed", "user_id": leader})
        ctx.hub.deliver(changes)
        ctx.jobs.wake("team-quota-recovery")
        admin_events.publish(("quota", None))

    def _reset_token_quota(params: dict[str, Any]) -> dict[str, Any]:
        result = service.reset_token_quota(
            params.get("user_ids"),
            lambda user_id: _operator_node_call({"user_id": user_id}, "user_token_quota_reset"),
            rpc_client_ip.get(),
        )
        changed = [entry for entry in result["results"] if entry["ok"]]
        _quota_changed([entry["user_id"] for entry in changed], {entry["record"]["node_id"] for entry in changed})
        return result

    def _notify_model_catalog_changed(user_ids: list[str]) -> None:
        if user_ids:
            _tctx().hub.deliver([{"type": "model_catalog:changed", "user_id": user_id} for user_id in user_ids])

    def _set_operator_model_group(params: dict[str, Any]) -> dict[str, Any]:
        def push(node_id: str, user: dict[str, Any]) -> dict[str, Any] | None:
            result = _push_user_projection(node_id, user)
            if isinstance(result, dict) and result.get("ok") is not False and not result.get("skipped"):
                if user.get("active") and user.get("kind") == "human":
                    _notify_model_catalog_changed([user["id"]])
            return result

        return _annotated(service.set_operator_model_group(params, push))

    def _set_channel_settings(params: dict[str, Any]) -> dict[str, Any]:
        result = service.set_channel_settings(params)
        _tctx().jobs.wake("channel-supervisor")
        return result

    def _delete_operator(params: dict[str, Any]) -> dict[str, Any]:
        """删号：先删归属节点上的账号（Linux 用户、个人目录、节点库记录），成功了再删控制面这一行。

        节点那一步失败就整体失败、控制面这行保留，节点恢复后管理员再删一次即可；
        反过来先删控制面，节点上的残留就再也对不上号了。
        """
        current = service.operator_view(operator_identifier(params))
        service.refuse_while_migrating(current["id"])
        tctx = _tctx()
        is_ai = current.get("kind") == "ai"
        if not is_ai:
            team_admin.check_human_deletable(tctx, current["id"])
        else:
            # 团队里还在的数字员工到团队空间删（节点清理 + 清引用）；这里只清没档案的遗留账号
            team_admin.refuse_live_ai(tctx, current["id"])
        node_id = str(current.get("home_node_id") or "")
        if node_id:
            _node_admin_call(node_id, "user_delete", {"user_id": current["id"]}, timeout=TREE_DELETE_TIMEOUT)
        result = service.delete_operator(current["id"])
        if not is_ai:
            team_admin.leave_all_spaces(tctx, current["id"])
        try:
            # 账号迁走过的节点还留着它的历史用量，控制面一删号就没有主了，顺手收走。
            _node_orphan_cleanup({})
        except Exception:  # noqa: BLE001 —— 账号已删，清不掉的留给下次孤儿清理
            log.warning("orphan usage cleanup after deleting %s failed", current["id"], exc_info=True)
        return result

    def _node_orphan_cleanup(params: dict[str, Any]) -> dict[str, Any]:
        """清旧版删号留在节点上的账号残留。不给 node_id 就逐个在线节点清。"""
        known = [str(v) for user in service.store.list_users() for v in (user.get("id"), user.get("username")) if v]
        node_ids = [str(params["node_id"])] if params.get("node_id") else [
            str(node["id"]) for node in service.list_nodes() if node.get("status") == "online"
        ]
        return {
            "nodes": {
                node_id: _node_admin_call(node_id, "orphan_cleanup", {"known": known}, timeout=TREE_DELETE_TIMEOUT)
                for node_id in node_ids
            }
        }

    def _client_log_list(params: dict[str, Any]) -> dict[str, Any]:
        """客户端日志上报的**清单**（编号 / 环境 / 时间）。

        管理员手里只有用户口述的编号。上报统一存在对象存储里，所以这里直接列，不用问各节点。
        正文按天取，走「日志」页的文件下载。
        """
        limit = max(1, min(int(params.get("limit") or 200), 500))
        rows = client_logs.list_uploads(
            objects, limit=limit, operator=params.get("operator"), code=params.get("code")
        )
        return {
            "uploads": [{**row, "node_id": "control-plane", "node_name": "控制面"} for row in rows],
            "errors": [],
        }

    def _log_user(token: str, operator: str) -> dict[str, Any]:
        """``operator:<用户名>`` 归属对应的账号；查不到就报错。"""
        username = token.split(":", 1)[1] or str(operator or "")
        try:
            return service.operator_view(username)
        except ControlPlaneError as error:
            raise ControlPlaneError(f"user not found: {username}") from error

    def _log_targets(
        scope: str,
        operator: str,
    ) -> list[tuple[str, dict[str, Any]]]:
        """把「归属」解析成「要问哪些节点、每个节点用什么参数」。

        归属是**一个面**上的取值（这份日志归谁）：

        - 空：这一天**所有归属** —— 各节点的进程日志 + 各账号的 daemon；
        - ``service``：控制面自己（进程日志只在本地，不问节点）；
        - ``node:<id>``：某一台节点的进程日志；
        - ``operator:<用户名>``：某个账号 —— daemon 只在归属节点上，只问那一台。

        客户端上报在对象存储里，不经节点，由 :func:`_client_log_scope` 另行筛选。
        节点侧的 name 列存的是 **user_id**，不是用户名——必须先在控制面解析。
        """
        nodes = [
            str(n.get("id") or "")
            for n in service.list_nodes_with_user_counts()
            if n.get("id") and n.get("status") != "disabled"
        ]
        token = str(scope or "").strip()
        if not token:
            return [(node_id, {"scope": "all"}) for node_id in nodes]
        if token == "service":
            return []
        if token.startswith("node:"):
            node_id = token.split(":", 1)[1]
            return [(node_id, {"scope": "service"})] if node_id in nodes else []
        if token.startswith("operator:"):
            current = _log_user(token, operator)
            home = str(current.get("home_node_id") or "")
            return [(home, {"scope": "operator", "user_id": str(current.get("id") or "")})] if home in nodes else []
        raise ControlPlaneError(f"unknown log scope: {token}")

    def _client_log_scope(scope: str, operator: str) -> frozenset[str] | None:
        """客户端上报按哪些 user_id 筛：``None`` = 全收，空集 = 不收，集合 = 指定账号。"""
        token = str(scope or "").strip()
        if not token:
            return None
        if token.startswith("operator:"):
            return frozenset({str(_log_user(token, operator).get("id") or "")})
        return frozenset()

    def _client_log_files(date: str, scope: str, operator: str) -> list[dict[str, Any]]:
        names = {str(u["id"]): str(u["username"]) for u in service.store.list_users()}
        return client_logs.day_files(
            objects, date=date, operator_ids=_client_log_scope(scope, operator), user_names=names
        )

    def _log_options(params: dict[str, Any]) -> dict[str, Any]:
        """「归属」选择器的候选项——同**一个面**上的取值。

        三种归属：控制面（平台自己）、每台节点（它的进程日志）、每个账号（它的 daemon 与
        上报）。都回答同一个问题「这份日志归谁」，所以能放进同一个下拉；不再有
        「全部（服务日志）」这种把**类别**和**归属**混在一起的说法。
        """
        nodes = [
            {"id": str(n.get("id") or ""), "name": str(n.get("name") or n.get("id") or "")}
            for n in service.list_nodes_with_user_counts()
            if n.get("id") and n.get("status") != "disabled"
        ]
        node_ids = {n["id"] for n in nodes}
        operators: list[dict[str, Any]] = []
        for user in service.store.list_users():
            home = str(user.get("home_node_id") or "")
            if not user.get("id") or home not in node_ids:
                continue  # 没有归属节点 = 日志无处可取，不列。
            operators.append(
                {
                    # id 也一并给：客户端上报里存的是 user_id，管理端按编号定位时要用它反查用户名。
                    "id": str(user.get("id") or ""),
                    "username": str(user.get("username") or ""),
                    "home_node_id": home,
                    "home_node_name": next((n["name"] for n in nodes if n["id"] == home), ""),
                }
            )
        return {"date": str(params.get("date") or ""), "nodes": nodes, "operators": operators}

    def _log_day_list(params: dict[str, Any]) -> dict[str, Any]:
        """列出某一天的日志**文件**（清单，不含正文）。

        页面单位是「文件」：先给你这一天有哪些文件，再下载某一个（**不预览**）。
        控制面自身 + 各节点的文件合并成一份清单。
        """
        from awb_common.admin import operator_diagnostics as diag_mod

        date = str(params.get("date") or "")
        scope = str(params.get("scope") or "")
        operator = str(params.get("operator") or "")
        targets = _log_targets(scope, operator)
        # 控制面自己的进程日志：只有「所有归属」或「归属=控制面」时才有它。
        want_cp = not str(scope or "").strip() or scope == "service"

        rows: list[dict[str, Any]] = []
        errors: list[dict[str, str]] = []
        if want_cp:
            for item in diag_mod.list_day_files(settings, date=date, service=True):
                rows.append({**item, "node_id": "control-plane", "node_name": "控制面"})
        for item in _client_log_files(date, scope, operator):
            rows.append({**{k: v for k, v in item.items() if k != "_code"}, "node_id": "control-plane", "node_name": "控制面"})
        node_names = {
            str(n.get("id") or ""): str(n.get("name") or n.get("id") or "")
            for n in service.list_nodes_with_user_counts()
        }
        target_ids = [node_id for node_id, _params in targets]
        target_params = dict(targets)
        fetched = call_nodes(
            target_ids,
            lambda node_id: _node_admin_call(
                node_id, "log_day_list", {**target_params[node_id], "date": date}, timeout=AGGREGATE_TIMEOUT
            ),
        )
        for (node_id, _node_params), (result, error) in zip(targets, fetched):
            if error is not None:
                errors.append({"node_id": node_id, "node_name": node_names.get(node_id) or node_id,
                               "error": str(error)})
                continue
            name = node_names.get(node_id) or node_id
            for item in (result or {}).get("files") or []:
                rows.append({**item, "node_id": node_id, "node_name": name})
        return {"date": date, "scope": scope, "operator": operator, "files": rows, "errors": errors}

    def _log_file_download(params: dict[str, Any]) -> dict[str, Any]:
        """取某一天某个日志文件的原始字节（``rel`` / ``node_id`` 来自清单）。

        管理端**不做预览**：日志是文件，看完要留底。所以这里返回 base64 正文，由 HTTP
        层回成附件。控制面自己的文件就地读，节点的走 ``log_file_download``。
        """
        from awb_common.admin import operator_diagnostics as diag_mod

        date = str(params.get("date") or "")
        scope = str(params.get("scope") or "")
        operator = str(params.get("operator") or "")
        rel = str(params.get("rel") or "")
        node_id = str(params.get("node_id") or "")
        if node_id == "control-plane":
            if rel.startswith("client/"):
                names = {str(u["id"]): str(u["username"]) for u in service.store.list_users()}
                result = client_logs.read_day_file(
                    objects, date=date, rel=rel, operator_ids=_client_log_scope(scope, operator), user_names=names
                )
            else:
                result = diag_mod.read_day_file_bytes(settings, date=date, rel=rel, service=True)
            if result is None:
                raise ControlPlaneError("log file not found or too large")
            return result
        for target_id, node_params in _log_targets(scope, operator):
            if target_id != node_id:
                continue
            body = {**node_params, "date": date, "rel": rel}
            return _node_admin_call(node_id, "log_file_download", body, timeout=AGGREGATE_TIMEOUT)
        raise ControlPlaneError("log file not in scope")

    def _usage_overview(params: dict[str, Any]) -> dict[str, Any]:
        return service.usage_overview(
            params,
            lambda node_id, start_date, end_date: _node_admin_call(
                node_id,
                "usage_overview",
                {"start_date": start_date, "end_date": end_date},
                timeout=AGGREGATE_TIMEOUT,
            ),
        )

    def _platform_settings_get(*, refresh_catalogs: bool = True) -> dict[str, Any]:
        # 目录快照归 app 层的两个 ModelCatalogSnapshotManager 管（它们要经
        # _node_admin_call 出站探测），service 只出不含目录的那部分。
        result = service.platform_settings()
        result.update(model_catalog_snapshots.get(refresh=refresh_catalogs))
        codex_snapshot = codex_model_catalog_snapshots.get(refresh=refresh_catalogs)
        result["codex_catalog"] = codex_snapshot["catalog"]
        result["codex_catalog_meta"] = codex_snapshot["catalog_meta"]
        # 目录快照由执行节点构建，节点要等下一次心跳才领到新探测结果（约 25s）；控制面才是
        # 探测结果的事实源，就存在它自己那份 runtime.config 里。这里用控制面持有的结果覆盖，
        # 管理端探测后即时可见，不用等节点，也不会被「探测前的旧目录按 300s TTL 锁住」。
        # 订阅模式的目录上报是权威，不受探测影响。管理员自定义档位同理，由控制面直接盖上。
        from awb_common.engine import models as modelsmod

        probes = result.get("effort_probes") or {}
        overrides = result.get("model_overrides") or {}
        for key, engine in (("catalog", ENGINE_CLAUDE), ("codex_catalog", ENGINE_CODEX)):
            modelsmod.apply_effort_probe_overlay(
                result.get(key),
                probes.get(engine) or {},
                engine=engine,
                overrides=overrides.get(engine) or {},
            )
        return result

    def _platform_settings_set(params: dict[str, Any]) -> dict[str, Any]:
        service.apply_platform_settings(params)
        if "auth_mode" in params:
            model_catalog_snapshots.mark_stale()
            _clear_probes_for_engine(ENGINE_CLAUDE)
        if "codex_auth_mode" in params:
            codex_model_catalog_snapshots.mark_stale()
            _clear_probes_for_engine(ENGINE_CODEX)
        if set(params) & {"gateway_base_url", "gateway_api_key", "clear_gateway_api_key"}:
            # 网关地址/key 变了,两个引擎共用同一个 lab 网关探测结果,codex 的
            # 缓存目录同样失效——只标 Claude 那份会让管理端 codex 目录继续显示
            # 换 key 之前探到的旧数据。档位探测结果是照着网关量的，同样失效。
            model_catalog_snapshots.mark_stale()
            codex_model_catalog_snapshots.mark_stale()
            _clear_probes_for_engine(ENGINE_CLAUDE)
            _clear_probes_for_engine(ENGINE_CODEX)
        return _platform_settings_get()

    def _clear_probes_for_engine(engine: str) -> None:
        """换认证模式 / 换网关后丢弃该引擎的档位探测结果。

        探测结果是照着**当时的网关**量出来的；换了上游，它就是错的。清掉让档位回落到
        新上游的目录上报（订阅模式的官方目录才是权威）或 bundled / 启发式。
        """
        current = service.runtime_config()["settings"]
        probes = dict(current.get("effort_probes") or {})
        if probes.pop(engine, None) is not None:
            service.update_runtime_settings({"effort_probes": probes})

    def _global_model_call(method: str, params: dict[str, Any], *, timeout: float = 10) -> Any:
        failures: list[str] = []
        nodes = _runtime_applied_model_nodes()
        if not nodes:
            raise ControlPlaneError(
                "no execution node has applied the current runtime config for model operation"
            )
        for node in nodes:
            try:
                return _node_admin_call(node["id"], method, params, timeout=timeout)
            except ControlPlaneError as error:
                failures.append(f"{node['id']}: {error}")
        raise ControlPlaneError("no execution node accepted model operation: " + "; ".join(failures))

    def _global_model_catalog_refresh(params: dict[str, Any]) -> dict[str, Any]:
        # C1（冻结决策）：刷新立即返回 pending，探节点 + 收敛在后台 singleflight 里跑。
        # 目录状态通知由刷新管理器发布。应用回执和截止时间唤醒后台等待。
        refreshed = model_catalog_snapshots.refresh()
        return {**_platform_settings_get(refresh_catalogs=False), **refreshed}

    def _global_codex_model_catalog_refresh(params: dict[str, Any]) -> dict[str, Any]:
        refreshed = codex_model_catalog_snapshots.refresh()
        out = _platform_settings_get(refresh_catalogs=False)
        out["codex_catalog"] = refreshed["catalog"]
        out["codex_catalog_meta"] = refreshed["catalog_meta"]
        return out

    def _engine_auth_mode(engine: str) -> str:
        """某引擎当前的认证模式（gateway / claude_subscription）。

        Claude 的模式在 ``auth_mode``，Codex 的在 ``codex_auth_mode``（ADR-0012 修订：
        认证模式按引擎各存一份）。读不到按 gateway 处理，与既有缺省一致。
        """
        values = service.runtime_config()["settings"]
        if engine == ENGINE_CODEX:
            return str(values.get("codex_auth_mode") or values.get("auth_mode") or "gateway")
        return str(values.get("auth_mode") or "gateway")

    def _global_effort_probe(params: dict[str, Any]) -> dict[str, Any]:
        """在一台执行节点上探档位，把结果并进 runtime.config 再推给所有节点。

        探测要真打上游，只有执行节点有网关出口，所以借其中一台跑；结果落控制面，
        保证多节点看到的档位一致（节点各探各的会漂）。失败不覆盖已有结果。
        """
        engine = str(params.get("engine") or "").strip().lower()
        if engine not in VALID_ENGINES:
            raise ControlPlaneError(f"engine required: {' | '.join(sorted(VALID_ENGINES))}")
        # 订阅模式的档位权威数据是官方目录，探测打的是网关、会拿错的答案盖掉它；
        # 在控制面就挡掉，省得白跑一趟节点。
        if _engine_auth_mode(engine) == "claude_subscription":
            raise ControlPlaneError(
                f"{engine} is in subscription mode: reasoning effort comes from the official "
                "catalog, not gateway probing"
            )
        raw_models = params.get("models")
        payload: dict[str, Any] = {"engine": engine}
        if isinstance(raw_models, list):
            payload["models"] = [str(m) for m in raw_models if str(m or "").strip()]
        # 探测要真打上游，比普通模型操作慢得多（逐模型逐档发请求）；给足超时，
        # 别让节点侧的探测还在跑、控制面这边先 10s 掐线。
        result = _global_model_call("effort_probe", payload, timeout=EFFORT_PROBE_TIMEOUT)
        results = result.get("results") if isinstance(result, dict) else None
        if isinstance(results, dict) and results:
            current = service.runtime_config()["settings"]
            probes = dict(current.get("effort_probes") or {})
            per_engine = dict(probes.get(engine) or {})
            per_engine.update(results)
            probes[engine] = per_engine
            service.update_runtime_settings({"effort_probes": probes})
            _mark_engine_catalog_stale(engine)
        out = _platform_settings_get()
        out["effort_probe"] = result
        return out

    def _global_effort_probe_clear(params: dict[str, Any]) -> dict[str, Any]:
        """清掉某引擎的探测结果并下发；档位回落到网关上报 / 启发式。"""
        engine = str(params.get("engine") or "").strip().lower()
        if engine not in VALID_ENGINES:
            raise ControlPlaneError(f"engine required: {' | '.join(sorted(VALID_ENGINES))}")
        current = service.runtime_config()["settings"]
        probes = dict(current.get("effort_probes") or {})
        probes.pop(engine, None)
        service.update_runtime_settings({"effort_probes": probes})
        _mark_engine_catalog_stale(engine)
        return _platform_settings_get()

    def _runtime_settings_set(params: dict[str, Any]) -> dict[str, Any]:
        result = service.update_runtime_settings(params)
        if "model_overrides" in params:
            # 覆盖改动会进 runtime.config 下发，两个引擎各自的目录都可能受影响
            # （front-end 只按引擎传，但那一路走的是下面的 override RPC）。
            model_catalog_snapshots.mark_stale()
            codex_model_catalog_snapshots.mark_stale()
        return result

    def _override_engine(params: dict[str, Any]) -> str | None:
        """覆盖 RPC 里的引擎；没传/传错返回 None，由调用方保守地标两份都 stale。

        这里不报错：service.set_model_override 已经先做过同样的校验并会抛出来，
        走到这一步说明引擎值合法。
        """
        raw = params.get("engine")
        if raw is None or str(raw).strip() == "":
            return None
        engine = str(raw).strip().lower()
        return engine if engine in VALID_ENGINES else None

    def _mark_engine_catalog_stale(engine: str | None) -> None:
        """覆盖改动只影响被改的那个引擎的目录，另一个不用重探。"""
        if engine == ENGINE_CODEX:
            codex_model_catalog_snapshots.mark_stale()
        elif engine == ENGINE_CLAUDE:
            model_catalog_snapshots.mark_stale()
        else:
            model_catalog_snapshots.mark_stale()
            codex_model_catalog_snapshots.mark_stale()

    def _model_group_delete(params: dict[str, Any]) -> dict[str, Any]:
        return service.delete_model_group(params)

    def _runtime_model_override_set(params: dict[str, Any]) -> dict[str, Any]:
        result = service.set_model_override(params)
        _mark_engine_catalog_stale(_override_engine(params))
        return result

    def _runtime_model_override_delete(params: dict[str, Any]) -> dict[str, Any]:
        result = service.clear_model_override(params)
        _mark_engine_catalog_stale(_override_engine(params))
        return result

    def _compliance_overview(params: dict[str, Any]) -> dict[str, Any]:
        return service.compliance_overview(
            params,
            lambda node_id, days, limit: _node_admin_call(
                node_id,
                "compliance_overview",
                {"days": days, "limit": limit},
                timeout=AGGREGATE_TIMEOUT,
            ),
        )

    engine_update_lock = RLock()
    # 一轮更新从发起起超过这个时长仍未到终态，就按失败显示，回滚和重试随之可用。
    # 节点自己的最坏耗时：每个引擎下载 ≤10 分钟 + npm install ≤10 分钟 + 校验与接管
    # 约 1 分钟，两个引擎在节点上串行，合计约 45 分钟；取 60 分钟，只兜节点挂死、
    # 下线不回这类自己报不出失败的情况，不抢正常慢的更新。
    ENGINE_UPDATE_TIMEOUT_SEC = 60 * 60
    ENGINE_UPDATE_RUNNING = frozenset({"pending", "downloading", "takeover"})

    def _engine_update_state() -> dict[str, Any]:
        """控制面只存目标版本；节点凭心跳领取、自己执行，进度见 _engine_update_view。"""
        value = service.store.get_platform_setting("engine.update")
        state = dict(value) if isinstance(value, dict) else {"generation": 0, "targets": {}}
        state.pop("nodes", None)
        return state

    def _engine_update_view() -> dict[str, Any]:
        state = _engine_update_state()
        generation = int(state.get("generation") or 0)
        try:
            started_at = datetime.fromisoformat(str(state.get("started_at") or "").replace("Z", "+00:00"))
            expired = (datetime.now(timezone.utc) - started_at).total_seconds() > ENGINE_UPDATE_TIMEOUT_SEC
        except ValueError:
            expired = False
        reported = {str(node["id"]): (node.get("metadata") or {}).get("engine_update") or {} for node in service.list_nodes()}
        nodes: dict[str, Any] = {}
        for node in service.list_nodes_with_user_counts():
            node_id = str(node["id"])
            entries: dict[str, Any] = {}
            for engine, version in (state.get("targets") or {}).items():
                if node_id not in (state.get("scope") or {}).get(engine, [node_id]):
                    continue
                progress = reported.get(node_id, {}).get(engine)
                if isinstance(progress, dict) and progress.get("task_id") == f"{generation}:{engine}":
                    entries[engine] = {**progress, "target_version": version}
                else:
                    entries[engine] = {"state": "pending" if node.get("status") == "online" else "offline", "target_version": version}
                if expired and entries[engine].get("state") in ENGINE_UPDATE_RUNNING:
                    entries[engine].update(
                        state="failed",
                        error=f"超过 {ENGINE_UPDATE_TIMEOUT_SEC // 60} 分钟没有完成（停在 {entries[engine]['state']}），按失败处理",
                    )
            nodes[node_id] = entries
        return {**state, "nodes": nodes}

    #: npm 查最新版要好几秒，管理端每进一次节点页都会调；10 分钟内复用，``force`` 才重查。
    ENGINE_LATEST_TTL_SEC = 600.0
    engine_latest_cache: dict[str, Any] = {}

    def _engine_latest(engine: str, package: str) -> str:
        try:
            request = urllib.request.Request(
                f"https://registry.npmjs.org/-/package/{package}/dist-tags",
                headers={"User-Agent": "beatrice-control-plane"},
            )
            with _NODE_DIRECT_OPENER.open(request, timeout=30) as response:
                payload = json_codec.loads(response.read() or b"{}")
            return str(payload["latest"])
        except Exception as error:  # noqa: BLE001
            raise ControlPlaneError(f"{engine} latest version unavailable: {error}") from error

    def _engine_update_check(params: dict[str, Any]) -> dict[str, Any]:
        """Resolve exact official versions once; nodes never choose their own latest."""
        cached = engine_latest_cache.get("result")
        if cached and not params.get("force") and time.monotonic() - engine_latest_cache["at"] < ENGINE_LATEST_TTL_SEC:
            return cached
        packages = (("claude", "@anthropic-ai%2fclaude-code"), ("codex", "@openai%2fcodex"))
        with ThreadPoolExecutor(max_workers=len(packages)) as pool:
            futures = {engine: pool.submit(_engine_latest, engine, package) for engine, package in packages}
            versions = {engine: future.result() for engine, future in futures.items()}
        result = {"versions": versions, "checked_at": iso_utc()}
        engine_latest_cache.update(result=result, at=time.monotonic())
        return result

    def _engine_update_running(engine: str | None = None) -> bool:
        return any(
            str(entry.get("state") or "") in ENGINE_UPDATE_RUNNING
            for entries in _engine_update_view()["nodes"].values()
            for name, entry in entries.items()
            if engine in (None, name)
        )

    def _string_list(params: dict[str, Any], key: str) -> list[str] | None:
        value = params.get(key)
        if value is None:
            return None
        if not isinstance(value, list) or not value or not all(isinstance(item, str) and item for item in value):
            raise ControlPlaneError(f"{key} must be a non-empty list of strings")
        return list(dict.fromkeys(value))

    def _engine_update_node_ids(params: dict[str, Any]) -> list[str] | None:
        node_ids = _string_list(params, "node_ids")
        unknown = sorted(set(node_ids or []) - {str(node["id"]) for node in service.list_nodes()})
        if unknown:
            raise ControlPlaneError("unknown node: " + ", ".join(unknown))
        return node_ids

    def _engine_update_start(params: dict[str, Any]) -> dict[str, Any]:
        engines = _string_list(params, "engines")
        if engines is not None and not set(engines) <= {"claude", "codex"}:
            raise ControlPlaneError("engines must be claude or codex")
        node_ids = _engine_update_node_ids(params)
        checked = _engine_update_check({"force": True})
        with engine_update_lock:
            if _engine_update_running():
                raise ControlPlaneError("engine update still running; wait for completion before starting another")
            generation = int(_engine_update_state().get("generation") or 0) + 1
            targets = {engine: version for engine, version in checked["versions"].items() if engines is None or engine in engines}
            state: dict[str, Any] = {"generation": generation, "targets": targets, "checked_at": checked["checked_at"], "started_at": iso_utc()}
            if node_ids is not None:
                state["scope"] = {engine: node_ids for engine in targets}
            service.store.set_platform_setting("engine.update", state, updated_by="admin")
            admin_events.expire("engine-updates", "timeout", ENGINE_UPDATE_TIMEOUT_SEC + 0.1)
        return _engine_update_view()

    def _engine_update_status(params: dict[str, Any]) -> dict[str, Any]:
        return _engine_update_view()

    def _engine_node_versions(params: dict[str, Any]) -> dict[str, Any]:
        def probe(node_id: str) -> dict[str, Any]:
            try:
                result = _node_admin_call(node_id, "engine_update_status", {}, timeout=15)
                return dict(result.get("running_versions") or {})
            except Exception as error:  # noqa: BLE001
                return {"error": str(error)[:500]}
        node_ids = [str(node["id"]) for node in service.list_nodes_with_user_counts() if node.get("status") == "online"]
        return {"nodes": dict(zip(node_ids, (result for result, _error in call_nodes(node_ids, probe))))}

    def _engine_update_rollback(params: dict[str, Any]) -> dict[str, Any]:
        engine = str(params.get("engine") or "").strip().lower()
        if engine not in {"claude", "codex"}:
            raise ControlPlaneError("engine must be claude or codex")
        node_ids = _engine_update_node_ids(params)
        with engine_update_lock:
            if _engine_update_running(engine):
                raise ControlPlaneError("engine update still running; wait for completion before rollback")
            # 先撤掉该引擎的目标版本，免得节点下一次心跳又把它装回去。
            state = _engine_update_state()
            state["generation"] = int(state.get("generation") or 0) + 1
            state["started_at"] = iso_utc()
            state.setdefault("targets", {}).pop(engine, None)
            (state.get("scope") or {}).pop(engine, None)
            service.store.set_platform_setting("engine.update", state, updated_by="admin")
        errors = []
        for node in service.list_nodes_with_user_counts():
            if node.get("status") != "online" or (node_ids is not None and str(node["id"]) not in node_ids):
                continue
            try:
                _node_admin_call(str(node["id"]), "engine_update_rollback", {"engine": engine}, timeout=60)
            except Exception as error:  # noqa: BLE001
                errors.append(f"{node.get('name') or node['id']}: {error}")
        if errors:
            raise ControlPlaneError("rollback failed on " + "; ".join(errors))
        return _engine_update_view()

    def _admin_node_get(params: dict[str, Any]) -> dict[str, Any]:
        node_id = str(params.get("node_id") or "")
        node = next(
            (n for n in service.list_nodes_with_user_counts() if n["id"] == node_id),
            None,
        )
        if node is None:
            raise NotFoundError(f"node not found: {node_id}")
        return node

    def _node_leader(params: dict[str, Any], save: bool = False) -> dict:
        from awb_cp.node_usage import leader_config
        if save and "user_id" not in params:
            raise ControlPlaneError("user_id is required (null to remove)")
        return leader_config(service, str(params.get("node_id") or ""), user_id=params.get("user_id"), save=save)

    def _set_shared_install_networks(params: dict[str, Any]) -> list[str]:
        networks = client_releases.set_shared_install_networks(params.get("networks"))
        team_ctx.hub.notify_client_release()
        return networks

    def _change_client_release(params: dict[str, Any], *, publish: bool) -> dict[str, Any]:
        action = client_releases.publish if publish else client_releases.withdraw
        result = action(params.get("version"))
        team_ctx.hub.notify_client_release()
        return result

    control_methods = {
        "whoami": lambda p: {"kind": "admin", "role": "admin"},
        "admin_engine_update_check": _engine_update_check,
        "admin_engine_update_start": _engine_update_start,
        "admin_engine_update_status": _engine_update_status,
        "admin_engine_node_versions": _engine_node_versions,
        "admin_engine_update_rollback": _engine_update_rollback,
        "admin_node_list": lambda p: {"nodes": service.list_nodes_with_user_counts()},
        "admin_node_get": lambda p: _admin_node_get(p),
        "admin_node_usage_leader_get": lambda p: _node_leader(p),
        "admin_node_usage_leader_set": lambda p: _node_leader(p, True),
        "admin_node_update": lambda p: service.update_node(
            str(p.get("node_id") or ""),
            name=p.get("name"),
            public_url=p.get("public_url"),
            status=p.get("status"),
        ),
        "admin_node_delete": lambda p: service.delete_node(str(p.get("node_id") or "")),
        "admin_operator_list": lambda p: {
            "operators": team_admin.annotate_operators(_tctx(), service.list_operators(), hide_deleted=True)
        },
        "admin_operator_get": _operator_get,
        "admin_operator_create": lambda p: _annotated(service.create_operator(p, _push_user_projection)),
        "admin_operator_update": _update_operator,
        "admin_operator_assign": _assign,
        "admin_operator_reset_password": _reset_password,
        "admin_operator_suspend": lambda p: _set_lifecycle(p, "suspended"),
        "admin_operator_resume": lambda p: _set_lifecycle(p, "active"),
        "admin_operator_archive": lambda p: _set_lifecycle(p, "archived"),
        "admin_operator_set_active": _set_active,
        "admin_operator_set_model_group": _set_operator_model_group,
        "admin_operator_migration_plan": lambda p: service.operator_migration_plan(p),
        "admin_operator_migrate": _migrate,
        "admin_operator_migration_status": lambda p: service.operator_migration_status(p),
        "admin_operator_migrate_cleanup_source": lambda p: service.cleanup_migrated_source(p),
        "admin_operator_migrate_cancel": lambda p: service.cancel_operator_migration(p),
        "admin_operator_migrate_discard": lambda p: service.discard_migration_staging(p),
        "admin_operator_delete": _delete_operator,
        "admin_team_space_list": lambda p: team_admin.space_list(_tctx()),
        "admin_team_space_get": _team_rpc(team_admin.space_get, "space_id"),
        "admin_team_member_set": _team_rpc(team_admin.member_set, "space_id", "user_id", "role"),
        "admin_team_space_delete": _team_rpc(team_admin.space_delete, "space_id"),
        "admin_team_employee_transfer": _team_rpc(team_admin.employee_transfer, "employee_id", "owner_id"),
        "admin_team_employee_archive": _team_rpc(
            lambda ctx, eid: team_admin.employee_set_archived(ctx, eid, archived=True), "employee_id"
        ),
        "admin_team_employee_restore": _team_rpc(
            lambda ctx, eid: team_admin.employee_set_archived(ctx, eid, archived=False), "employee_id"
        ),
        "admin_team_employee_delete": _team_rpc(team_admin.employee_delete, "employee_id"),
        "admin_node_orphan_cleanup": _node_orphan_cleanup,
        "admin_model_group_list": lambda p: service.model_group_overview(),
        "admin_model_group_create": lambda p: service.create_model_group(p),
        "admin_model_group_update": lambda p: service.update_model_group(p),
        "admin_model_group_delete": _model_group_delete,
        "admin_model_group_set_default": lambda p: service.set_default_model_group(p),
        "admin_usage_overview": _usage_overview,
        "admin_token_quota_list": lambda p: service.quota_overview(
            lambda node_id: _node_admin_call(
                node_id, "user_quota_list", {}, timeout=AGGREGATE_TIMEOUT
            )
        ),
        "admin_token_quota_reset": _reset_token_quota,
        "admin_token_quota_resets": lambda p: {
            "resets": service.store.list_token_quota_resets(200, user_id=str(p.get("user_id") or "") or None)
        },
        "admin_compliance_overview": _compliance_overview,
        "admin_channel_settings_get": lambda p: service.channel_settings_view(),
        "admin_channel_settings_set": _set_channel_settings,
        "admin_channel_installation_list": lambda p: team_channels.admin_list_installations(_tctx()),
        "admin_channel_installation_connect": lambda p: team_channels.admin_connect_installation(
            _tctx(), str(p.get("employee_id") or ""), str(p.get("channel_type") or ""), p.get("config")
        ),
        "admin_channel_installation_disconnect": lambda p: team_channels.admin_disconnect_installation(
            _tctx(), str(p.get("installation_id") or "")
        ),
        "admin_ldap_settings_get": lambda p: service.ldap_settings_view(),
        "admin_ldap_settings_set": lambda p: service.set_ldap_settings(p),
        "admin_ldap_settings_test": lambda p: service.test_ldap_settings(p),
        "admin_ldap_directory": lambda p: service.ldap_directory(),
        "admin_operator_ldap_bind": lambda p: service.bind_ldap_users(p.get("bindings")),
        "admin_ldap_provision": lambda p: service.provision_ldap_users(p, _push_user_projection),
        "admin_ldap_sync_status": lambda p: service.ldap_sync_status(),
        "admin_ldap_sync_run": lambda p: service.sync_ldap_users(),
        "admin_platform_settings_get": lambda p: _platform_settings_get(refresh_catalogs=p.get("refresh_catalogs") is not False),
        "admin_platform_settings_set": _platform_settings_set,
        "admin_global_model_catalog_refresh": _global_model_catalog_refresh,
        "admin_global_codex_model_catalog_refresh": _global_codex_model_catalog_refresh,
        "admin_global_model_connection_test": lambda p: _global_model_call(
            "model_connection_test",
            {
                "model_id": str(p.get("model_id") or ""),
                # 两个引擎说不同协议，探测必须按引擎走各自的端点；缺参数由节点报错。
                "engine": str(p.get("engine") or ""),
            },
        ),
        "admin_global_effort_probe": _global_effort_probe,
        "admin_global_effort_probe_clear": _global_effort_probe_clear,
        "admin_global_model_override_set": lambda p: (
            _runtime_model_override_set(p), _platform_settings_get()
        )[1],
        "admin_global_model_override_delete": lambda p: (
            _runtime_model_override_delete(p), _platform_settings_get()
        )[1],
        # C5（冻结决策）：自动刷新读 CP 已存的心跳快照（≤30s 陈旧 + stale 标识），
        # 只有 refresh=True 的手动「立即采集」透传给节点做完整 probe。
        # 必须原样透传调用方的 `refresh`：资源页轮询帧不传（走心跳快照），首帧与
        # 「立即采集」传 true（直打节点）。
        "admin_node_runtime_snapshot": _runtime_runtime_snapshot,
        "admin_node_settings_get": _node_proxy("settings_get"),
        "admin_node_settings_patch": _runtime_settings_set,
        "admin_node_model_catalog_refresh": _node_proxy("model_catalog_refresh"),
        "admin_node_model_connection_test": _node_proxy("model_connection_test"),
        "admin_node_model_override_set": _runtime_model_override_set,
        "admin_node_model_override_delete": _runtime_model_override_delete,
        "admin_node_claude_credential_status": _node_no_params_proxy("claude_credential_status"),
        "admin_node_claude_credential_sync": _node_no_params_proxy("claude_credential_sync"),
        "admin_node_claude_credential_verify": _node_no_params_proxy("claude_credential_verify"),
        "admin_node_claude_credential_clear": _node_no_params_proxy("claude_credential_clear"),
        "admin_node_claude_usage": _node_proxy("claude_usage"),
        "admin_node_codex_credential_status": _node_no_params_proxy("codex_credential_status"),
        "admin_node_codex_credential_sync": _node_no_params_proxy("codex_credential_sync"),
        "admin_node_codex_credential_verify": _node_no_params_proxy("codex_credential_verify"),
        "admin_node_codex_credential_clear": _node_no_params_proxy("codex_credential_clear"),
        "admin_node_codex_usage": _node_proxy("codex_usage", timeout=45),
        "admin_node_session_list": _node_session_list,
        "admin_node_session_stop": lambda p: _node_admin_call(
            str(p.get("node_id") or ""),
            "session_stop",
            {"session_id": str(p.get("session_id") or "")},
        ),
        "admin_client_log_list": _client_log_list,
        "admin_log_options": _log_options,
        "admin_log_day_list": _log_day_list,
        "admin_log_file_download": _log_file_download,
        "admin_operator_node_detail": lambda p: _operator_node_call(p, "user_detail"),
        "admin_operator_node_workspace_list": lambda p: _operator_node_call(p, "user_workspace_list"),
        "admin_operator_node_workspace_create": lambda p: _operator_node_call(p, "user_workspace_create"),
        "admin_operator_node_quota_set": lambda p: _operator_node_call(p, "user_quota_set"),
        "admin_operator_node_doctor": lambda p: _operator_node_call(p, "user_doctor"),
        "admin_operator_node_provision": lambda p: _operator_node_call(p, "user_provision"),
        "admin_operator_node_runtime_stop": lambda p: _operator_node_call(p, "user_runtime_stop"),
        "admin_operator_node_usage": lambda p: _operator_node_call(p, "user_usage"),
        "admin_operator_node_data_cleanup": lambda p: _operator_node_call(p, "user_data_cleanup"),
        "admin_operator_node_session_list": lambda p: _operator_node_call(p, "session_list"),
        "admin_client_release_list": lambda p: client_releases.list(),
        "admin_client_release_get_shared_install_networks": lambda p: client_releases.shared_install_networks(),
        "admin_client_release_set_shared_install_networks": _set_shared_install_networks,
        "admin_client_release_get": lambda p: client_releases.get(p.get("version")),
        "admin_client_release_save": lambda p: client_releases.save(p),
        "admin_client_release_publish": lambda p: _change_client_release(p, publish=True),
        "admin_client_release_withdraw": lambda p: _change_client_release(p, publish=False),
        "admin_node_upgrade_overview": lambda p: node_upgrades.overview(),
        "admin_node_image_delete": lambda p: node_upgrades.delete_image(p.get("version")),
        "admin_node_upgrade_start": lambda p: node_upgrades.start(p.get("version"), p.get("node_ids")),
        "admin_node_upgrade_log": lambda p: node_upgrades.log(p.get("job_id"), p.get("offset")),
    }

    from awb_cp.node_install import NodeInstallService

    node_installs = NodeInstallService(
        store, node_upgrades, service,
        lambda node_id, method, params: _node_admin_call(node_id, method, params, timeout=60 if method.endswith("_verify") else 10),
        on_changed=lambda: admin_events.publish(("node-deployments", None), ("upgrader-work", None),
                                                ("node-deployment-ready", None)),
        on_heartbeat=lambda job_id, delay: admin_events.expire("node-deployments", job_id, delay),
    )
    app.state.node_installs = node_installs
    service.node_assignment_blocked = node_installs.blocks_assignment
    control_methods.update({
        "admin_node_install_overview": lambda p: node_installs.overview(),
        "admin_node_install_configure": node_installs.configure,
        "admin_node_install_start": node_installs.start,
        "admin_node_install_action": node_installs.action,
    })

    from awb_cp import space_cleanup

    space = space_cleanup.SpaceCleanup(store=service.store, service=service, node_call=_node_admin_call)
    rpc_client_ip: contextvars.ContextVar[str | None] = contextvars.ContextVar("rpc_client_ip", default=None)
    control_methods.update(space_cleanup.control_methods(space, rpc_client_ip.get))

    @app.post("/rpc")
    def control_rpc(
        payload: RpcBody, request: Request, authorization: str | None = Header(default=None)
    ) -> Any:
        _require_admin(authorization)
        rpc_client_ip.set(request.client.host if request.client else None)
        handler = control_methods.get(payload.method)
        if handler is None:
            # 未知方法多半是管理端前端与服务端版本对不上；带上方法名才修得动。
            log.warning("control rpc unknown method=%s", payload.method)
            return JSONResponse(
                status_code=404,
                content={"error": f"unknown control method {payload.method}", "code": "unknown_method"},
            )
        # 失败的请求补一行带方法名的日志：访问日志里的 `POST /rpc 400` 答不出调了什么，
        # 而这是管理员操作排障时唯一需要的那个字段。
        started = time.perf_counter()
        response = _result(lambda: handler(payload.params or {}))
        if getattr(response, "status_code", 200) >= 400:
            log.warning(
                "control rpc failed method=%s status=%s elapsedMs=%d",
                payload.method,
                response.status_code,
                int((time.perf_counter() - started) * 1000),
            )
        return response

    @app.post("/admin/client-releases/assets")
    async def upload_release_asset(
        request: Request,
        version: str = Query(...),
        platform: str = Query(...),
        authorization: str | None = Header(default=None),
        x_filename: str = Header(default=""),
    ) -> Any:
        # 先认管理员、再读 body：旧实现把 file 当 Form/File 参数，FastAPI 会在鉴权
        # 之前解析 multipart 并 spool 到 /tmp，匿名请求即可打满 CP 磁盘。
        _require_admin(authorization)
        filename = unquote(x_filename) if x_filename else ""
        if not filename:
            return JSONResponse(
                status_code=400,
                content={"error": "X-Filename header required", "code": "invalid_file"},
            )
        capacity = int(getattr(client_releases, "max_upload_bytes", 0) or 0)
        declared = request.headers.get("content-length")
        if capacity and declared and declared.isdigit() and int(declared) > capacity:
            return JSONResponse(
                status_code=413,
                content={"error": "file exceeds upload size limit", "code": "file_too_large"},
            )
        try:
            return {
                "result": await client_releases.upload(
                    version, platform, filename, _RawBodyReader(request)
                )
            }
        except ClientReleaseError as exc:
            return JSONResponse(
                status_code=exc.status,
                content={"error": exc.message, "code": exc.code},
            )

    @app.put("/admin/node-images/{version}")
    async def upload_node_image(
        version: str,
        request: Request,
        authorization: str | None = Header(default=None),
        x_release_signature: str = Header(default=""),
    ) -> Any:
        _require_admin(authorization)
        try:
            return {"result": await node_upgrades.upload(version, x_release_signature, request.stream())}
        except NodeUpgradeError as exc:
            return JSONResponse(status_code=exc.status, content={"error": exc.message, "code": exc.code})

    # 执行器（AWB_ROLE=node-upgrader）专用：它主动来领任务、取镜像、回传日志。
    # CP 没有任何往执行器推命令的通道。
    def _require_upgrader(authorization: str | None) -> None:
        from awb_common.auth import secrets_equal

        expected = os.environ.get("AWB_UPGRADER_TOKEN", "")
        if not expected or not secrets_equal(_bearer(authorization), expected):
            raise HTTPException(status_code=401, detail={"error": "upgrader token required", "code": "auth_upgrader_required"})

    @app.post("/upgrader/claim")
    def upgrader_claim(payload: dict[str, Any], authorization: str | None = Header(default=None)) -> Any:
        _require_upgrader(authorization)

        def claim() -> dict[str, Any] | None:
            wait_sec = payload.get("wait_sec")
            if isinstance(wait_sec, bool) or not isinstance(wait_sec, (int, float)) or not 0 <= wait_sec <= 25:
                raise NodeUpgradeError("wait_sec 必须在 0 到 25 之间", "invalid_parameter")
            executor_key = str(payload.get("public_key") or "")
            deadline = time.monotonic() + wait_sec
            while True:
                seen = admin_events.version("upgrader-work")
                job = node_installs.claim(executor_key)
                if job is not None:
                    return {"kind": "install", "job": job}
                job = node_upgrades.claim()
                if admin_events.expire("node-upgrades", "executor", 30.1):
                    admin_events.publish(("node-upgrades", "executor"))
                if job is not None:
                    return {"kind": "upgrade", "job": job}
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                admin_events.wait("upgrader-work", seen, remaining)

        return _result(claim)

    def _installer_wait_command(job_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        deadline = time.monotonic() + 20
        while True:
            version = admin_events.version("node-deployments")
            command = node_installs.take_command(job_id, payload)
            remaining = deadline - time.monotonic()
            if command["reply"] is not None or command["cancel_requested"] or remaining <= 0:
                return command
            admin_events.wait("node-deployments", version, remaining)

    def _installer_wait_ready(job_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        deadline = time.monotonic() + 20
        while True:
            version = admin_events.version("node-deployment-ready")
            try:
                return node_installs.ready(job_id, payload)
            except NodeUpgradeError as error:
                remaining = deadline - time.monotonic()
                if error.code != "node_not_ready" or remaining <= 0:
                    raise
                admin_events.wait("node-deployment-ready", version, remaining)

    @app.post("/upgrader/install/{job_id}/{operation}")
    def installer_progress(job_id: str, operation: str, payload: dict[str, Any], authorization: str | None = Header(default=None)) -> Any:
        _require_upgrader(authorization)
        handlers = {"progress": node_installs.progress, "admit": node_installs.admit,
                    "authorized": node_installs.authorized, "ready": _installer_wait_ready,
                    "command": _installer_wait_command}
        if operation not in handlers:
            raise HTTPException(status_code=404, detail="unknown operation")
        return _result(lambda: handlers[operation](job_id, payload))

    @app.get("/upgrader/node-images/{version}")
    def upgrader_image(version: str, authorization: str | None = Header(default=None)) -> Any:
        _require_upgrader(authorization)
        try:
            key = node_upgrades.image_object(version)
            size = objects.stat(key).size if key else None
        except NodeUpgradeError as exc:
            return JSONResponse(status_code=exc.status, content={"error": exc.message, "code": exc.code})
        except objectstore.ObjectNotFound:
            size = None
        if size is None:
            return JSONResponse(status_code=404, content={"error": "image not found", "code": "not_found"})
        return StreamingResponse(
            objects.iter_bytes(key), media_type="application/x-tar", headers={"Content-Length": str(size)}
        )

    @app.post("/upgrader/jobs/{job_id}/log")
    def upgrader_log(job_id: str, payload: dict[str, Any], authorization: str | None = Header(default=None)) -> Any:
        _require_upgrader(authorization)
        def append() -> None:
            node_upgrades.append_log(job_id, str(payload.get("text") or ""))
            if admin_events.expire("node-upgrades", "executor", 30.1):
                admin_events.publish(("node-upgrades", "executor"))
            admin_events.publish(("node-upgrade-log", job_id))
        return _result(append)

    @app.post("/upgrader/jobs/{job_id}/finish")
    def upgrader_finish(job_id: str, payload: dict[str, Any], authorization: str | None = Header(default=None)) -> Any:
        _require_upgrader(authorization)
        return _result(
            lambda: node_upgrades.finish(job_id, payload.get("status"), payload.get("results"), payload.get("error"))
        )

    def _release_json(request: Request, loader: Any, *, cacheable: bool = True) -> Any:
        try:
            payload = loader()
        except ClientReleaseError as exc:
            return JSONResponse(
                status_code=exc.status,
                content={"error": exc.message, "code": exc.code},
            )
        etag = json_etag(payload)
        cache_control = "public, max-age=60, must-revalidate" if cacheable else "private, no-store"
        headers = {"ETag": etag, "Cache-Control": cache_control}
        if request.headers.get("if-none-match") == etag:
            return Response(status_code=304, headers=headers)
        return JSONResponse(content=payload, headers=headers)

    @app.get("/client-updates/manifest-{platform}.json")
    def release_manifest(platform: str, request: Request) -> Any:
        source_ip = request.client.host if request.client else None
        return _release_json(
            request, lambda: client_releases.manifest(platform, source_ip), cacheable=False
        )

    @app.get("/client-updates/notice/{platform}/index.json")
    def release_notice_index(platform: str, request: Request) -> Any:
        return _release_json(request, lambda: client_releases.notice_index(platform))

    @app.get("/client-updates/notice/{platform}/{version}.json")
    def release_notice(platform: str, version: str, request: Request) -> Any:
        return _release_json(request, lambda: client_releases.notice(platform, version))

    @app.get("/client-updates/files/{path:path}")
    def release_file(path: str, request: Request) -> Any:
        try:
            # C2：ETag 只从发布元数据取（上传时已算好的 sha256），下载路径
            # 零读盘算哈希；未登记/已撤回/大小与元数据不符的资源在这里直接
            # 404，绝不现场 hash 兜底。
            source_ip = request.client.host if request.client else None
            asset, key = client_releases.asset_for_download(path, source_ip)
            size = int(asset["size"])
            etag = f'"{asset["sha256"]}"'
            headers = {
                "ETag": etag,
                "Accept-Ranges": "bytes",
                "Cache-Control": "private, no-cache",
                "Content-Disposition": f'attachment; filename="{quote(PurePosixPath(key).name)}"',
            }
            if_none_match = request.headers.get("if-none-match")
            range_header = request.headers.get("range")
            if range_header and request.headers.get("if-range") not in (None, etag):
                range_header = None
            if not range_header:
                # Range/If-Range 之外的一般缓存协商：If-None-Match 命中元数据
                # ETag 就回 304，客户端安装包缓存不必每次重拉。
                if if_none_match is not None and if_none_match.strip() == etag:
                    return Response(status_code=304, headers=headers)
                headers["Content-Length"] = str(size)
                return StreamingResponse(
                    objects.iter_bytes(key),
                    media_type=content_type(PurePosixPath(key).name),
                    headers=headers,
                )
            start, end = parse_single_range(range_header, size)
            headers.update(
                {
                    "Content-Length": str(end - start + 1),
                    "Content-Range": f"bytes {start}-{end}/{size}",
                }
            )
            return StreamingResponse(
                objects.iter_bytes(key, start, end - start + 1),
                status_code=206,
                media_type=content_type(PurePosixPath(key).name),
                headers=headers,
            )
        except ClientReleaseError as exc:
            response = JSONResponse(
                status_code=exc.status,
                content={"error": exc.message, "code": exc.code},
            )
            if exc.code == "shared_install_required":
                response.headers["Cache-Control"] = "private, no-store"
            if exc.status == 416:
                response.headers["Content-Range"] = f"bytes */{locals().get('size', 0)}"
            return response

    @app.get("/admin/logs/export")
    def export_logs_day(
        request: Request,
        date: str = Query(...),
        scope: str = Query(default=""),
        operator: str = Query(default=""),
        authorization: str | None = Header(default=None),
    ) -> Any:
        """把**某一天**的原始日志打成一个 zip 下载。

        归属由 ``scope`` 决定（``service`` / ``node:<id>`` / ``operator:<用户名>``，空 =
        全部）。zip 里按**归属**分目录：``control-plane/``、``<节点名>/``、``<归属节点名>/<用户名>/``。
        文件名是规范名（``<归属>-<日期>.<扩展名>``）。节点一次只回传一个文件（走
        ``/internal/admin/transfer/log`` 流式路由），不再整批 base64；zip 先写进
        ``SpooledTemporaryFile``（超过 32 MiB 落到临时文件），再分块回给浏览器。
        超过单文件 / 整包上限或读失败的文件都写进 ``_errors.txt``，不再静默跳过。
        """
        _require_admin(authorization)
        if not re.match(r"^\d{4}-\d{2}-\d{2}$", str(date or "")):
            raise HTTPException(status_code=400, detail="date must be YYYY-MM-DD")

        from awb_common.admin import operator_diagnostics as diag_mod

        targets = _log_targets(scope, operator)
        want_cp = not str(scope or "").strip() or scope == "service"
        label = (str(scope or "").replace(":", "-").replace("/", "_") or "all") + (
            f"-{operator}" if operator and not scope else ""
        )

        import tempfile
        import zipfile

        spool = tempfile.SpooledTemporaryFile(max_size=32 * 1024 * 1024, mode="w+b")
        errors: list[str] = []
        total = 0

        def too_big(arcname: str, size: int) -> bool:
            nonlocal total
            if size > LOG_EXPORT_MAX_FILE_BYTES:
                errors.append(f"{arcname}: skipped: file over {LOG_EXPORT_MAX_FILE_BYTES // (1024 * 1024)} MiB")
                return True
            if total + size > LOG_EXPORT_MAX_BYTES:
                errors.append(f"{arcname}: skipped: export over {LOG_EXPORT_MAX_BYTES // (1024 * 1024 * 1024)} GiB")
                return True
            return False

        try:
            with zipfile.ZipFile(spool, "w", zipfile.ZIP_DEFLATED) as archive:
                # 控制面自己的进程日志不挂在任何节点里，直接就地读（服务级故障时它恰恰最要紧）。
                if want_cp:
                    for info in diag_mod.day_file_map(settings, date=date, service=True).values():
                        arcname = f"control-plane/{info['name']}"
                        path = info["path"]
                        try:
                            size = path.stat().st_size
                        except OSError as error:
                            errors.append(f"{arcname}: {error}")
                            continue
                        if too_big(arcname, size):
                            continue
                        try:
                            archive.write(path, arcname=arcname)
                        except OSError as error:
                            errors.append(f"{arcname}: {error}")
                            continue
                        total += size
                # 客户端上报在对象存储里，按归属用户名分目录（与账号的 daemon 日志放一起）。
                for item in _client_log_files(date, scope, operator):
                    arcname = f"control-plane/{item['owner']}/{item['name']}"
                    try:
                        data = client_logs.read_body(objects, date, item)
                    except Exception as error:  # noqa: BLE001
                        errors.append(f"{arcname}: {error}")
                        continue
                    if data is None:
                        errors.append(f"{arcname}: read failed")
                        continue
                    if too_big(arcname, len(data)):
                        continue
                    archive.writestr(arcname, data)
                    total += len(data)
                node_names = {
                    str(n.get("id") or ""): str(n.get("name") or n.get("id") or "")
                    for n in service.list_nodes_with_user_counts()
                }
                target_ids = [node_id for node_id, _params in targets]
                target_params = dict(targets)
                listed = call_nodes(
                    target_ids,
                    lambda node_id: _node_admin_call(
                        node_id, "log_day_list", {**target_params[node_id], "date": date},
                        timeout=AGGREGATE_TIMEOUT,
                    ),
                )
                for (node_id, node_params), (result, error) in zip(targets, listed):
                    node_dir = (node_names.get(node_id) or node_id).replace("/", "_")
                    if error is not None:
                        errors.append(f"{node_id}: {error}")
                        continue
                    for item in (result or {}).get("files") or []:
                        name = str(item.get("name") or "log")
                        owner = str(item.get("owner") or "")
                        # 进程日志直接放节点目录下——文件名已经带了节点名（``node_w-...``），再套一层
                        # 归属目录是重复。账号的 daemon / 上报才进以用户名为名的子目录：一个账号
                        # 有好几份，子目录是给它们分组的。
                        if str(item.get("kind")) == "service":
                            arcname = f"{node_dir}/{name}"
                        elif owner:
                            arcname = f"{node_dir}/{owner}/{name}"
                        else:
                            arcname = f"{node_dir}/{name}"
                        if too_big(arcname, int(item.get("bytes") or 0)):
                            continue
                        try:
                            with _node_transfer_open(
                                node_id,
                                "/internal/admin/transfer/log",
                                date=date,
                                rel=str(item.get("rel") or ""),
                                **node_params,
                            ) as response:
                                data = response.read(LOG_EXPORT_MAX_FILE_BYTES + 1)
                        except Exception as error:  # noqa: BLE001
                            errors.append(f"{arcname}: {error}")
                            continue
                        if too_big(arcname, len(data)):
                            continue
                        archive.writestr(arcname, data)
                        total += len(data)
                if errors:
                    archive.writestr("_errors.txt", "\n".join(errors) + "\n")

            size = spool.tell()
            spool.seek(0)
        except Exception:
            spool.close()
            raise

        def chunks() -> Any:
            try:
                while True:
                    chunk = spool.read(1024 * 1024)
                    if not chunk:
                        break
                    yield chunk
            finally:
                spool.close()

        filename = f"beatrice-{label}-{date}.zip"
        return StreamingResponse(
            chunks(),
            media_type="application/zip",
            headers={
                "Content-Disposition": f'attachment; filename="{filename}"',
                "Content-Length": str(size),
            },
        )

    @app.get("/admin/logs/file")
    def download_log_file(
        request: Request,
        date: str = Query(...),
        rel: str = Query(...),
        node_id: str = Query(...),
        scope: str = Query(default=""),
        operator: str = Query(default=""),
        authorization: str | None = Header(default=None),
    ) -> Any:
        """下载单**个**日志文件（``rel`` / ``node_id`` 来自清单）。

        只有下载，没有预览：日志是文件，看完要留底。控制面把节点回传的 base64 还原成
        附件响应；文件名用规范名（``<归属>-<日期>.<扩展名>``）。
        """
        _require_admin(authorization)
        if not re.match(r"^\d{4}-\d{2}-\d{2}$", str(date or "")):
            raise HTTPException(status_code=400, detail="date must be YYYY-MM-DD")

        import base64

        try:
            blob = _log_file_download(
                {"date": date, "rel": rel, "node_id": node_id, "scope": scope, "operator": operator}
            )
        except ControlPlaneError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        try:
            data = base64.b64decode(blob.get("b64") or "")
        except Exception as error:  # noqa: BLE001
            raise HTTPException(status_code=502, detail="corrupt log payload") from error
        name = str(blob.get("name") or "log")
        return Response(
            content=data,
            media_type="application/octet-stream",
            headers={
                # 文件名可能是纯 ASCII（规范名里归属段洗过），但仍按 RFC 5987 编码，稳妥。
                "Content-Disposition": f"attachment; filename*=UTF-8''{quote(name)}",
                "Content-Length": str(len(data)),
            },
        )

    static_admin = Path(__file__).resolve().parent / "static" / "admin"
    assets = static_admin / "assets"
    if assets.is_dir():
        app.mount("/admin/assets", StaticFiles(directory=str(assets)), name="admin-assets")

    def _admin_index() -> FileResponse:
        index = static_admin / "index.html"
        if not index.is_file():
            raise HTTPException(status_code=404, detail="admin ui not built")
        return FileResponse(
            index,
            headers={"Cache-Control": "no-cache, no-store, must-revalidate"},
        )

    @app.get("/admin")
    @app.get("/admin/")
    def admin_index() -> FileResponse:
        return _admin_index()

    @app.get("/admin/{path:path}")
    def admin_spa(path: str) -> FileResponse:
        if path.startswith("assets/") or path.startswith("client-releases/"):
            raise HTTPException(status_code=404, detail="not found")
        candidate = (static_admin / path).resolve()
        try:
            candidate.relative_to(static_admin.resolve())
        except ValueError as exc:
            raise HTTPException(status_code=404, detail="not found") from exc
        return FileResponse(candidate) if candidate.is_file() else _admin_index()

    # 用户使用文档：server/control-plane/docs-site 构建出的静态站，镜像构建时放进来（/docs 是接口文档）
    static_help = Path(__file__).resolve().parent / "static" / "help"
    if static_help.is_dir():
        mimetypes.add_type("image/webp", ".webp")  # 老版本 Python 的 mimetypes 不认 webp，会回 octet-stream
        app.mount("/help", StaticFiles(directory=str(static_help), html=True), name="user-help")

    from awb_cp.team import mount_team
    from awb_cp.team.core import TeamContext

    team_ctx = TeamContext(
        store=store,
        settings=settings,
        signer=signer,
        service=service,
        node_call=lambda node_id, method, params, timeout=30: _node_admin_call(
            node_id, method, params, timeout=timeout
        ),
        push_projection=_push_user_projection,
    )
    # 空间清理规则的定时触发挂在同一个后台任务调度器上
    def _daily_space_cleanup() -> float | None:
        space.tick(set())
        return space.next_daily_delay()

    def _threshold_space_cleanup() -> None:
        keys = team_ctx.jobs.take_keys("space-cleanup-thresholds")
        if keys:
            space.tick(None if "*" in keys else keys, daily=False)

    def _space_rules_changed() -> None:
        team_ctx.jobs.wake("space-cleanup-daily")
        team_ctx.jobs.wake("space-cleanup-thresholds", key="*")

    team_ctx.jobs.add_deadline("space-cleanup-daily", _daily_space_cleanup, threaded=True)
    team_ctx.jobs.add_deadline("space-cleanup-thresholds", _threshold_space_cleanup, threaded=True)
    space.on_rules_changed = _space_rules_changed
    _space_rules_changed()
    # AD 里停用 / 删掉的人自动停用并踢下线，改名跟着改
    team_ctx.jobs.add("ldap-sync", ldap_auth.SYNC_INTERVAL_SEC, service.sync_ldap_users, threaded=True)
    service.notify_user_revoked = lambda user_id: team_ctx.hub.deliver([
        {"type": "session:revoked", "user_id": user_id},
    ])
    from awb_cp import feedback_updates

    feedback_updates.register_job(team_ctx)
    mount_team(app, team_ctx)

    # 控制面重启后已有在线节点和升级也有各自的截止时间。
    now = datetime.now(timezone.utc)
    for node in service.list_nodes():
        heartbeat = node.get("last_heartbeat_at")
        if node.get("status") == "online" and heartbeat:
            try:
                remaining = settings.node_offline_after_sec - (now - datetime.fromisoformat(heartbeat)).total_seconds()
            except ValueError:
                continue
            if remaining > 0:
                admin_events.expire("nodes", node["id"], remaining + 0.1)
    if started_at := _engine_update_state().get("started_at"):
        try:
            remaining = ENGINE_UPDATE_TIMEOUT_SEC - (now - datetime.fromisoformat(started_at)).total_seconds()
        except ValueError:
            remaining = 0
        if remaining > 0:
            admin_events.expire("engine-updates", "timeout", remaining + 0.1)
    return app
