"""飞书 / Lark 渠道适配器（ADR-0043），照 Multica ``server/internal/integrations/lark`` 搬入。

企业自建应用机器人，长连接（WebSocket）模式：
- 控制面拿 App ID（``app_key``）和 App Secret 调 ``POST /callback/ws/endpoint`` 换取单次 WSS 连接地址，
  主动连飞书服务器收事件、回 proto2 ``pbbp2.Frame`` ACK，并按服务端下发的 ``PingInterval`` 发送应用层二进制心跳。
- 按会话排队顺序处理入站消息（``Dispatcher``），避免读循环被耗时查询阻塞；仅支持单聊（p2p）与群聊 @ 机器人（``union_id`` 优先、回退 ``open_id``）。
- 入站支持纯文本、富文本（``post``，含内联图片/文件）、独立图片/文件/音视频、引用回复与合并转发（``merge_forward``）展开；附件在身份、成员与调用权限校验通过后才延迟下载。
- 出站根据正文是否含 Markdown 自动选择原生纯文本气泡或 Schema 2.0 Markdown 卡片；群聊里附带原生 ``<at>`` 提醒并尽量回在原消息/话题线程；支持回传图片和文件，以及 ``Typing`` 处理中表情回执、``/issue`` 任务结果回传。
"""

from __future__ import annotations

import dataclasses
import logging
import mimetypes
import os
import posixpath
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable

from sqlalchemy import select
from sqlalchemy.orm import Session
from websockets.exceptions import ConnectionClosed
from websockets.sync.client import connect as ws_connect

from awb_common import json_codec
from awb_cp.team import channel_engine as ce
from awb_cp.team import models as tm
from awb_cp.team.core import iso

log = logging.getLogger("awb.team.channel.feishu")

TYPE = "feishu"
DEFAULT_API_BASE = "https://open.feishu.cn"
LARK_API_BASE = "https://open.larksuite.com"

HTTP_TIMEOUT_SEC = 10.0
RESOURCE_TIMEOUT_SEC = 45.0
MAX_RESOURCE_BYTES = 100 << 20
MAX_INBOUND_MEDIA_BYTES = 30 << 20
MAX_INBOUND_MEDIA_ITEMS = 8
MEDIA_FETCH_CONCURRENCY = 2
IMAGE_UPLOAD_MAX_BYTES = 10_000_000
FILE_UPLOAD_MAX_BYTES = 30_000_000
TOKEN_SAFETY_MARGIN_SEC = 60.0

TOKEN_ERROR_CODES = {99991663, 99991664}
THREAD_REPLY_UNSUPPORTED_CODES = {230011, 230019, 230050, 230071, 230072, 230111}
TYPING_EMOJI = "Typing"
JOB_TIMEOUT_SEC = 120.0
_JOB = threading.local()

RECENT_CONTEXT_SIZE = 10
RECENT_SCAN_SIZE = 30
MAX_RECENT_IMAGES = 5
MAX_RECENT_TEXT_CHARS = 1000
HISTORY_DEFAULT_LIMIT = 30
HISTORY_MAX_LIMIT = 50

_FEISHU_KNOWN_FILE_TYPES = {"opus", "mp4", "pdf", "doc", "xls", "ppt"}


class ApiError(RuntimeError):
    """飞书开放平台返回业务错误码或非 2xx HTTP 状态。"""

    def __init__(self, path: str, status: int, code: int, msg: str, raw: str = "") -> None:
        detail = f"code={code} msg={msg!r}" if code or msg else f"http {status}"
        super().__init__(f"feishu: {path}: {detail}")
        self.path = path
        self.status = status
        self.code = code
        self.msg = msg
        self.raw = raw


def _api_base(config: dict[str, Any] | None = None) -> str:
    override = os.environ.get("AWB_FEISHU_API_BASE", "").strip().rstrip("/")
    if override:
        return override
    if isinstance(config, dict) and str(config.get("region") or "").strip().lower() == "lark":
        return LARK_API_BASE
    return DEFAULT_API_BASE


def _budget(timeout: float) -> float:
    deadline = getattr(_JOB, "deadline", None)
    if deadline is None:
        return timeout
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError(f"feishu: inbound message processing exceeded {JOB_TIMEOUT_SEC:g}s")
    return min(timeout, left)


def _str(value: Any) -> str:
    return value if isinstance(value, str) else ""


def _parse_lark_error(raw: bytes) -> tuple[int, str]:
    if not raw:
        return 0, ""
    try:
        data = json_codec.loads(raw)
    except ValueError:
        return 0, ""
    if not isinstance(data, dict):
        return 0, ""
    try:
        code = int(data.get("code") or 0)
    except (TypeError, ValueError):
        code = 0
    return code, str(data.get("msg") or "")


def _default_http_request(
    url: str,
    method: str,
    headers: dict[str, str],
    body: bytes | None,
    timeout: float,
    max_bytes: int = 4 << 20,
) -> tuple[int, dict[str, str], bytes]:
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=_budget(timeout)) as resp:
            status = resp.status
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            raw = resp.read(max_bytes + 1)
    except urllib.error.HTTPError as error:
        status = error.code
        resp_headers = {k.lower(): v for k, v in (error.headers.items() if error.headers else [])}
        raw = error.read(1 << 20)
    if len(raw) > max_bytes:
        raise RuntimeError(f"feishu: response exceeds {max_bytes} bytes")
    return status, resp_headers, raw


#: 单测替换此回调即可拦截全部飞书 HTTP 调用（(url, method, headers, body, timeout) -> (status, resp_headers, raw_bytes)）
http_request: Callable[[str, str, dict[str, str], bytes | None, float], tuple[int, dict[str, str], bytes]] = (
    lambda url, method, headers, body, timeout: _default_http_request(url, method, headers, body, timeout)
)


# ---------------------------------------------------------------------------
# Protobuf Frame 编解码（Multica ws_frame.go，字节级兼容 oapi-sdk-go/v3/ws pbbp2.Frame）
# ---------------------------------------------------------------------------

METHOD_CONTROL = 0
METHOD_DATA = 1

HEADER_TYPE = "type"
TYPE_EVENT = "event"
TYPE_CARD = "card"
TYPE_PING = "ping"
TYPE_PONG = "pong"
HEADER_MESSAGE_ID = "message_id"
HEADER_SUM = "sum"
HEADER_SEQ = "seq"

_WIRE_VARINT = 0
_WIRE_FIXED64 = 1
_WIRE_BYTES = 2
_WIRE_FIXED32 = 5


@dataclass(frozen=True)
class FrameHeader:
    key: str
    value: str


@dataclass
class Frame:
    seq_id: int = 0
    log_id: int = 0
    service: int = 0
    method: int = 0
    headers: list[FrameHeader] = field(default_factory=list)
    payload_encoding: str = ""
    payload_type: str = ""
    payload: bytes | None = None
    log_id_new: str = ""

    def header_value(self, key: str) -> str:
        for h in self.headers:
            if h.key == key:
                return h.value
        return ""


def _append_varint(buf: bytearray, val: int) -> None:
    val &= 0xFFFFFFFFFFFFFFFF
    while val >= 0x80:
        buf.append((val & 0x7F) | 0x80)
        val >>= 7
    buf.append(val)


def _append_tag(buf: bytearray, field_num: int, wire_type: int) -> None:
    _append_varint(buf, (field_num << 3) | wire_type)


def _append_bytes(buf: bytearray, field_num: int, raw: bytes) -> None:
    _append_tag(buf, field_num, _WIRE_BYTES)
    _append_varint(buf, len(raw))
    buf.extend(raw)


def _append_string(buf: bytearray, field_num: int, text: str) -> None:
    _append_bytes(buf, field_num, text.encode("utf-8"))


def marshal_frame(frame: Frame) -> bytes:
    """按 pbbp2.Frame 的 gogo proto2 线形格式编码，与官方 Go SDK 逐字节一致。"""
    buf = bytearray()
    # 1..4 required varints：即使为 0 也必须写出；int32 按 uint32 编码（兼容负数）
    _append_tag(buf, 1, _WIRE_VARINT)
    _append_varint(buf, frame.seq_id)
    _append_tag(buf, 2, _WIRE_VARINT)
    _append_varint(buf, frame.log_id)
    _append_tag(buf, 3, _WIRE_VARINT)
    _append_varint(buf, frame.service & 0xFFFFFFFF)
    _append_tag(buf, 4, _WIRE_VARINT)
    _append_varint(buf, frame.method & 0xFFFFFFFF)

    # 5 repeated Headers
    for h in frame.headers:
        sub = bytearray()
        _append_string(sub, 1, h.key)
        _append_string(sub, 2, h.value)
        _append_bytes(buf, 5, bytes(sub))

    # 6, 7, 9 无条件写出（空字符串也会写入 tag + length=0）
    _append_string(buf, 6, frame.payload_encoding)
    _append_string(buf, 7, frame.payload_type)

    # 8 Payload 仅在非 None 时写出
    if frame.payload is not None:
        _append_bytes(buf, 8, frame.payload)

    _append_string(buf, 9, frame.log_id_new)
    return bytes(buf)


def _consume_varint(buf: bytes, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    limit = min(len(buf), pos + 10)
    while pos < limit:
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, pos
        shift += 7
    raise ValueError("ws frame: truncated or overflowed varint")


def _consume_bytes(buf: bytes, pos: int) -> tuple[bytes, int]:
    length, pos = _consume_varint(buf, pos)
    if length < 0 or pos + length > len(buf):
        raise ValueError("ws frame: truncated length-delimited field")
    return buf[pos : pos + length], pos + length


def _to_int32(val: int) -> int:
    val &= 0xFFFFFFFF
    return val - 0x100000000 if val >= 0x80000000 else val


def _skip_field(buf: bytes, pos: int, wire_type: int) -> int:
    if wire_type == _WIRE_VARINT:
        _, pos = _consume_varint(buf, pos)
        return pos
    if wire_type == _WIRE_FIXED64:
        if pos + 8 > len(buf):
            raise ValueError("ws frame: truncated fixed64 field")
        return pos + 8
    if wire_type == _WIRE_BYTES:
        _, pos = _consume_bytes(buf, pos)
        return pos
    if wire_type == _WIRE_FIXED32:
        if pos + 4 > len(buf):
            raise ValueError("ws frame: truncated fixed32 field")
        return pos + 4
    raise ValueError(f"ws frame: unsupported wire type {wire_type}")


def _unmarshal_header(raw: bytes) -> FrameHeader:
    key, value = "", ""
    pos = 0
    while pos < len(raw):
        tag, pos = _consume_varint(raw, pos)
        num, wt = tag >> 3, tag & 0x07
        if num == 1:
            if wt != _WIRE_BYTES:
                raise ValueError(f"ws frame: header.key expects bytes, got {wt}")
            b, pos = _consume_bytes(raw, pos)
            key = b.decode("utf-8", errors="replace")
        elif num == 2:
            if wt != _WIRE_BYTES:
                raise ValueError(f"ws frame: header.value expects bytes, got {wt}")
            b, pos = _consume_bytes(raw, pos)
            value = b.decode("utf-8", errors="replace")
        else:
            pos = _skip_field(raw, pos, wt)
    return FrameHeader(key=key, value=value)


def unmarshal_frame(raw: bytes) -> Frame:
    if not raw:
        raise ValueError("ws frame: empty buffer")
    frame = Frame()
    pos = 0
    while pos < len(raw):
        tag, pos = _consume_varint(raw, pos)
        num, wt = tag >> 3, tag & 0x07
        if num == 1:
            if wt != _WIRE_VARINT:
                raise ValueError(f"ws frame: field 1 expects varint, got {wt}")
            frame.seq_id, pos = _consume_varint(raw, pos)
        elif num == 2:
            if wt != _WIRE_VARINT:
                raise ValueError(f"ws frame: field 2 expects varint, got {wt}")
            frame.log_id, pos = _consume_varint(raw, pos)
        elif num == 3:
            if wt != _WIRE_VARINT:
                raise ValueError(f"ws frame: field 3 expects varint, got {wt}")
            v, pos = _consume_varint(raw, pos)
            frame.service = _to_int32(v)
        elif num == 4:
            if wt != _WIRE_VARINT:
                raise ValueError(f"ws frame: field 4 expects varint, got {wt}")
            v, pos = _consume_varint(raw, pos)
            frame.method = _to_int32(v)
        elif num == 5:
            if wt != _WIRE_BYTES:
                raise ValueError(f"ws frame: field 5 expects bytes, got {wt}")
            hb, pos = _consume_bytes(raw, pos)
            frame.headers.append(_unmarshal_header(hb))
        elif num == 6:
            if wt != _WIRE_BYTES:
                raise ValueError(f"ws frame: field 6 expects bytes, got {wt}")
            b, pos = _consume_bytes(raw, pos)
            frame.payload_encoding = b.decode("utf-8", errors="replace")
        elif num == 7:
            if wt != _WIRE_BYTES:
                raise ValueError(f"ws frame: field 7 expects bytes, got {wt}")
            b, pos = _consume_bytes(raw, pos)
            frame.payload_type = b.decode("utf-8", errors="replace")
        elif num == 8:
            if wt != _WIRE_BYTES:
                raise ValueError(f"ws frame: field 8 expects bytes, got {wt}")
            b, pos = _consume_bytes(raw, pos)
            frame.payload = bytes(b)
        elif num == 9:
            if wt != _WIRE_BYTES:
                raise ValueError(f"ws frame: field 9 expects bytes, got {wt}")
            b, pos = _consume_bytes(raw, pos)
            frame.log_id_new = b.decode("utf-8", errors="replace")
        else:
            pos = _skip_field(raw, pos, wt)
    return frame


def new_ping_frame(service_id: int) -> Frame:
    return Frame(
        method=METHOD_CONTROL,
        service=service_id,
        headers=[FrameHeader(HEADER_TYPE, TYPE_PING)],
    )


def new_pong_frame(service_id: int) -> Frame:
    return Frame(
        method=METHOD_CONTROL,
        service=service_id,
        headers=[FrameHeader(HEADER_TYPE, TYPE_PONG)],
    )


def new_ack_frame(inbound: Frame, *, ok: bool = True) -> Frame:
    code = 200 if ok else 500
    return Frame(
        seq_id=inbound.seq_id,
        log_id=inbound.log_id,
        service=inbound.service,
        method=inbound.method,
        headers=list(inbound.headers),
        payload=f'{{"code":{code},"headers":null,"data":null}}'.encode("utf-8"),
        log_id_new=inbound.log_id_new,
    )


# ---------------------------------------------------------------------------
# 分片事件重组（Multica ws_chunk_assembler.go）
# ---------------------------------------------------------------------------


@dataclass
class _ChunkEntry:
    chunks: list[bytes | None]
    received: int
    deadline: float


class ChunkAssembler:
    """按 message_id 重组多帧分片事件，未收齐前不返回也不回 ACK，超时条目懒清理。"""

    def __init__(self, ttl_sec: float = 5.0, now: Callable[[], float] = time.monotonic) -> None:
        self.ttl_sec = ttl_sec if ttl_sec > 0 else 5.0
        self.now = now
        self._lock = threading.Lock()
        self._buf: dict[str, _ChunkEntry] = {}

    def _gc_locked(self) -> int:
        now = self.now()
        expired = [mid for mid, entry in self._buf.items() if now > entry.deadline]
        for mid in expired:
            del self._buf[mid]
        return len(expired)

    def admit(self, message_id: str, total: int, seq: int, payload: bytes) -> tuple[bytes | None, bool]:
        if not message_id or total <= 0 or seq < 0 or seq >= total:
            return None, False
        with self._lock:
            self._gc_locked()
            entry = self._buf.get(message_id)
            if entry is None:
                entry = _ChunkEntry(chunks=[None] * total, received=0, deadline=self.now() + self.ttl_sec)
                self._buf[message_id] = entry
            elif len(entry.chunks) != total:
                return None, False
            if entry.chunks[seq] is None:
                entry.received += 1
            entry.chunks[seq] = bytes(payload)
            entry.deadline = self.now() + self.ttl_sec
            if entry.received < len(entry.chunks):
                return None, False
            assembled = b"".join(chunk for chunk in entry.chunks if chunk is not None)
            del self._buf[message_id]
            return assembled, True

    def pending_count(self) -> int:
        with self._lock:
            return len(self._buf)


def _parse_chunk_headers(frame: Frame) -> tuple[int, int, str]:
    try:
        total = int(frame.header_value(HEADER_SUM) or 0)
    except ValueError:
        total = 0
    try:
        seq = int(frame.header_value(HEADER_SEQ) or 0)
    except ValueError:
        seq = 0
    return total, seq, frame.header_value(HEADER_MESSAGE_ID)


# ---------------------------------------------------------------------------
# 开放平台 HTTP 调用与 Token 缓存（Multica http_client.go / http_client_media.go / ws_endpoint.go）
# ---------------------------------------------------------------------------

_tokens: dict[tuple[str, str], tuple[str, float]] = {}
_token_locks: dict[tuple[str, str], threading.Lock] = {}
_tokens_lock = threading.Lock()


def invalidate_token(app_id: str, api_base: str = "") -> None:
    with _tokens_lock:
        if api_base:
            _tokens.pop((api_base, app_id), None)
        else:
            for key in [k for k in _tokens if k[1] == app_id]:
                _tokens.pop(key, None)


def fetch_tenant_access_token(app_id: str, app_secret: str, api_base: str = DEFAULT_API_BASE) -> tuple[str, int]:
    if not app_id or not app_secret:
        raise RuntimeError("feishu: missing app_id / app_secret")
    path = "/open-apis/auth/v3/tenant_access_token/internal"
    raw_body = json_codec.dump_bytes({"app_id": app_id, "app_secret": app_secret})
    status, _, raw = http_request(
        api_base + path,
        "POST",
        {"Content-Type": "application/json; charset=utf-8", "Accept": "application/json"},
        raw_body,
        HTTP_TIMEOUT_SEC,
    )
    code, msg = _parse_lark_error(raw)
    if not 200 <= status < 300:
        raise ApiError(path, status, code, msg, raw[:512].decode("utf-8", errors="replace"))
    data = json_codec.loads(raw) if raw else {}
    if not isinstance(data, dict):
        raise ApiError(path, status, 0, "invalid json response")
    if int(data.get("code") or 0) != 0 or not data.get("tenant_access_token"):
        raise ApiError(path, status, int(data.get("code") or 0), str(data.get("msg") or ""))
    return str(data["tenant_access_token"]), int(data.get("expire") or 0)


def tenant_access_token(app_id: str, app_secret: str, api_base: str = DEFAULT_API_BASE) -> str:
    cache_key = (api_base, app_id)
    with _tokens_lock:
        lock = _token_locks.setdefault(cache_key, threading.Lock())
    with lock:
        cached = _tokens.get(cache_key)
        if cached and cached[1] > time.monotonic():
            return cached[0]
        token, expire = fetch_tenant_access_token(app_id, app_secret, api_base)
        ttl = max(float(expire), TOKEN_SAFETY_MARGIN_SEC * 2)
        _tokens[cache_key] = (token, time.monotonic() + ttl - TOKEN_SAFETY_MARGIN_SEC)
        return token


def feishu_api(
    app_id: str,
    app_secret: str,
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    *,
    api_base: str = DEFAULT_API_BASE,
    timeout: float = HTTP_TIMEOUT_SEC,
) -> dict[str, Any]:
    """调用带 tenant_access_token 的 JSON API，遇 99991663/99991664（含 HTTP 400）自动刷新重试一次。"""
    payload = json_codec.dump_bytes(body) if body is not None else None
    for attempt in (0, 1):
        token = tenant_access_token(app_id, app_secret, api_base)
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        if payload is not None:
            headers["Content-Type"] = "application/json; charset=utf-8"
        status, _, raw = http_request(api_base + path, method, headers, payload, timeout)
        code, msg = _parse_lark_error(raw)
        if not 200 <= status < 300:
            if code in TOKEN_ERROR_CODES and attempt == 0:
                invalidate_token(app_id, api_base)
                continue
            raise ApiError(path, status, code, msg, raw[:512].decode("utf-8", errors="replace"))
        data = json_codec.loads(raw) if raw else {}
        if not isinstance(data, dict):
            raise ApiError(path, status, 0, "invalid json response")
        resp_code = int(data.get("code") or 0)
        if resp_code != 0:
            if resp_code in TOKEN_ERROR_CODES and attempt == 0:
                invalidate_token(app_id, api_base)
                continue
            raise ApiError(path, status, resp_code, str(data.get("msg") or ""))
        return data
    raise AssertionError("unreachable")


def _encode_multipart(fields: list[tuple[str, str]], file_field: str, filename: str, data: bytes) -> tuple[bytes, str]:
    boundary = f"----beatricefeishu{uuid.uuid4().hex}"
    safe_name = (filename or "file").replace('"', "_").replace("\r", "").replace("\n", "")
    parts: list[bytes] = []
    for k, v in fields:
        parts.append(
            (
                f"--{boundary}\r\n"
                f'Content-Disposition: form-data; name="{k}"\r\n\r\n'
                f"{v}\r\n"
            ).encode("utf-8")
        )
    parts.append(
        (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="{file_field}"; filename="{safe_name}"\r\n'
            f"Content-Type: application/octet-stream\r\n\r\n"
        ).encode("utf-8")
    )
    parts.append(data)
    parts.append(f"\r\n--{boundary}--\r\n".encode("utf-8"))
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def feishu_upload(
    app_id: str,
    app_secret: str,
    path: str,
    fields: list[tuple[str, str]],
    file_field: str,
    filename: str,
    data: bytes,
    *,
    api_base: str = DEFAULT_API_BASE,
) -> dict[str, Any]:
    body, content_type = _encode_multipart(fields, file_field, filename, data)
    for attempt in (0, 1):
        token = tenant_access_token(app_id, app_secret, api_base)
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": content_type,
            "Accept": "application/json",
        }
        status, _, raw = http_request(api_base + path, "POST", headers, body, RESOURCE_TIMEOUT_SEC)
        code, msg = _parse_lark_error(raw)
        if not 200 <= status < 300:
            if code in TOKEN_ERROR_CODES and attempt == 0:
                invalidate_token(app_id, api_base)
                continue
            raise ApiError(path, status, code, msg, raw[:512].decode("utf-8", errors="replace"))
        parsed = json_codec.loads(raw) if raw else {}
        if not isinstance(parsed, dict):
            raise ApiError(path, status, 0, "invalid upload json response")
        resp_code = int(parsed.get("code") or 0)
        if resp_code != 0:
            if resp_code in TOKEN_ERROR_CODES and attempt == 0:
                invalidate_token(app_id, api_base)
                continue
            raise ApiError(path, status, resp_code, str(parsed.get("msg") or ""))
        return parsed
    raise AssertionError("unreachable")


@dataclass(frozen=True)
class WSEndpoint:
    url: str
    service_id: int
    ping_interval_sec: float


def open_ws_endpoint(app_id: str, app_secret: str, api_base: str = DEFAULT_API_BASE) -> WSEndpoint:
    """换取飞书长连接单次 WSS 地址，绝不缓存。"""
    path = "/callback/ws/endpoint"
    payload = json_codec.dump_bytes({"AppID": app_id, "AppSecret": app_secret})
    status, _, raw = http_request(
        api_base + path,
        "POST",
        {"Content-Type": "application/json; charset=utf-8", "locale": "zh"},
        payload,
        HTTP_TIMEOUT_SEC,
    )
    code, msg = _parse_lark_error(raw)
    if not 200 <= status < 300:
        raise ApiError(path, status, code, msg, raw[:512].decode("utf-8", errors="replace"))
    parsed = json_codec.loads(raw) if raw else {}
    if not isinstance(parsed, dict):
        raise ApiError(path, status, 0, "invalid ws endpoint response")
    resp_code = int(parsed.get("code") or 0)
    data = parsed.get("data") if isinstance(parsed.get("data"), dict) else {}
    ws_url = str(data.get("URL") or "")
    if resp_code != 0 or not ws_url:
        raise ApiError(path, status, resp_code, str(parsed.get("msg") or "missing URL"))
    parsed_url = urllib.parse.urlsplit(ws_url)
    sid_raw = urllib.parse.parse_qs(parsed_url.query).get("service_id", [""])[0]
    if not sid_raw:
        raise RuntimeError("feishu: ws endpoint url missing service_id")
    try:
        service_id = int(sid_raw)
    except ValueError as error:
        raise RuntimeError(f"feishu: invalid service_id {sid_raw!r}") from error
    cfg = data.get("ClientConfig") if isinstance(data.get("ClientConfig"), dict) else {}
    ping_sec = float(cfg.get("PingInterval") or 120)
    if ping_sec <= 0:
        ping_sec = 120.0
    return WSEndpoint(url=ws_url, service_id=service_id, ping_interval_sec=ping_sec)


@dataclass(frozen=True)
class BotInfo:
    open_id: str
    union_id: str = ""
    app_name: str = ""


def get_bot_info(app_id: str, app_secret: str, api_base: str = DEFAULT_API_BASE) -> BotInfo:
    resp = feishu_api(app_id, app_secret, "GET", "/open-apis/bot/v3/info", api_base=api_base)
    bot = resp.get("bot") if isinstance(resp.get("bot"), dict) else {}
    open_id = str(bot.get("open_id") or "").strip()
    if not open_id:
        raise RuntimeError("feishu: /open-apis/bot/v3/info missing open_id (please enable Bot capability)")
    app_name = str(bot.get("app_name") or "").strip()
    union_id = ""
    try:
        q = urllib.parse.urlencode({"user_id_type": "open_id"})
        u_resp = feishu_api(
            app_id,
            app_secret,
            "GET",
            f"/open-apis/contact/v3/users/{urllib.parse.quote(open_id, safe='')}?{q}",
            api_base=api_base,
        )
        u_data = u_resp.get("data") if isinstance(u_resp.get("data"), dict) else {}
        user = u_data.get("user") if isinstance(u_data.get("user"), dict) else {}
        union_id = str(user.get("union_id") or "").strip()
    except Exception as error:  # noqa: BLE001 - 通讯录权限可能受限，单机器人场景用 open_id 即可
        log.debug("feishu: bot union_id lookup skipped for %s: %s", app_id, error)
    return BotInfo(open_id=open_id, union_id=union_id, app_name=app_name)


def validate_credentials(values: dict[str, str]) -> None:
    """连接时当场换 token 并查一次机器人信息，不要求飞书长连接先订阅（飞书必须先连上长连接才能保存订阅）。"""
    try:
        get_bot_info(values["app_key"], values["app_secret"], _api_base(values))
    except Exception as error:  # noqa: BLE001
        raise ValueError(f"飞书凭证校验失败（请检查 App ID / App Secret 及是否开启机器人能力）：{error}") from error


def _parse_content_disposition_filename(header_val: str) -> str:
    if not header_val:
        return ""
    m = re.search(r"filename\*\s*=\s*(?:UTF-8''|utf-8'')([^;\s]+)", header_val)
    if m:
        return urllib.parse.unquote(m.group(1)).strip('"\'')
    m = re.search(r'filename\s*=\s*"([^"]+)"', header_val)
    if m:
        return m.group(1)
    m = re.search(r"filename\s*=\s*([^;\s]+)", header_val)
    return m.group(1).strip('"\'') if m else ""


def download_resource(
    app_id: str,
    app_secret: str,
    message_id: str,
    file_key: str,
    res_type: str,
    *,
    api_base: str = DEFAULT_API_BASE,
) -> tuple[bytes, str, str]:
    """下载消息附件或 bot_image，返回 ``(data, content_type, filename)``。"""
    if res_type == "bot_image":
        path = f"/open-apis/im/v1/images/{urllib.parse.quote(file_key, safe='')}"
    else:
        q = urllib.parse.urlencode({"type": res_type}) if res_type else ""
        path = f"/open-apis/im/v1/messages/{urllib.parse.quote(message_id, safe='')}/resources/{urllib.parse.quote(file_key, safe='')}"
        if q:
            path += "?" + q

    for attempt in (0, 1):
        token = tenant_access_token(app_id, app_secret, api_base)
        status, resp_headers, raw = http_request(
            api_base + path,
            "GET",
            {"Authorization": f"Bearer {token}"},
            None,
            RESOURCE_TIMEOUT_SEC,
        )
        code, msg = _parse_lark_error(raw) if "json" in resp_headers.get("content-type", "").lower() or not 200 <= status < 300 else (0, "")
        if not 200 <= status < 300:
            if code in TOKEN_ERROR_CODES and attempt == 0:
                invalidate_token(app_id, api_base)
                continue
            raise ApiError(path, status, code, msg, raw[:512].decode("utf-8", errors="replace"))
        content_type = resp_headers.get("content-type", "").split(";", 1)[0].strip() or "application/octet-stream"
        if "json" in content_type.lower() and code != 0:
            if code in TOKEN_ERROR_CODES and attempt == 0:
                invalidate_token(app_id, api_base)
                continue
            raise ApiError(path, status, code, msg)
        filename = _parse_content_disposition_filename(resp_headers.get("content-disposition", ""))
        return raw, content_type, filename
    raise AssertionError("unreachable")


def lark_file_type_for(filename: str) -> str:
    ext = posixpath.splitext((filename or "").strip())[1].lstrip(".").lower()
    return ext if ext in _FEISHU_KNOWN_FILE_TYPES else "stream"


def upload_image(app_id: str, app_secret: str, filename: str, data: bytes, *, api_base: str = DEFAULT_API_BASE) -> str:
    if not data:
        raise RuntimeError("feishu: empty image body")
    if len(data) > IMAGE_UPLOAD_MAX_BYTES:
        raise RuntimeError(f"feishu: image exceeds {IMAGE_UPLOAD_MAX_BYTES} bytes")
    resp = feishu_upload(
        app_id,
        app_secret,
        "/open-apis/im/v1/images",
        [("image_type", "message")],
        "image",
        posixpath.basename(filename or "image.png") or "image.png",
        data,
        api_base=api_base,
    )
    key = str((resp.get("data") or {}).get("image_key") or "")
    if not key:
        raise RuntimeError("feishu: upload image returned empty image_key")
    return key


def upload_file(
    app_id: str,
    app_secret: str,
    filename: str,
    data: bytes,
    *,
    api_base: str = DEFAULT_API_BASE,
) -> tuple[str, str]:
    if not data:
        raise RuntimeError("feishu: empty file body")
    if len(data) > FILE_UPLOAD_MAX_BYTES:
        raise RuntimeError(f"feishu: file exceeds {FILE_UPLOAD_MAX_BYTES} bytes")
    name = posixpath.basename(filename or "file") or "file"
    ftype = lark_file_type_for(name)
    resp = feishu_upload(
        app_id,
        app_secret,
        "/open-apis/im/v1/files",
        [("file_type", ftype), ("file_name", name)],
        "file",
        name,
        data,
        api_base=api_base,
    )
    key = str((resp.get("data") or {}).get("file_key") or "")
    if not key:
        raise RuntimeError("feishu: upload file returned empty file_key")
    return key, ftype


def get_message_items(app_id: str, app_secret: str, message_id: str, *, api_base: str = DEFAULT_API_BASE) -> list[dict[str, Any]]:
    q = urllib.parse.urlencode({"user_id_type": "open_id", "card_msg_content_type": "user_card_content"})
    path = f"/open-apis/im/v1/messages/{urllib.parse.quote(message_id, safe='')}?{q}"
    resp = feishu_api(app_id, app_secret, "GET", path, api_base=api_base)
    data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
    items = data.get("items")
    return [it for it in items if isinstance(it, dict)] if isinstance(items, list) else []


def list_messages(
    app_id: str,
    app_secret: str,
    container_id: str,
    *,
    container_id_type: str = "chat",
    sort_type: str = "ByCreateTimeDesc",
    page_size: int = RECENT_SCAN_SIZE,
    page_token: str = "",
    api_base: str = DEFAULT_API_BASE,
) -> tuple[list[dict[str, Any]], str, bool]:
    """调用飞书会话历史接口 GET /open-apis/im/v1/messages 拉取群聊或话题消息。"""
    params: dict[str, str] = {
        "container_id_type": container_id_type,
        "container_id": container_id,
        "sort_type": sort_type,
        "page_size": str(max(1, min(int(page_size or HISTORY_DEFAULT_LIMIT), HISTORY_MAX_LIMIT))),
    }
    if page_token:
        params["page_token"] = page_token
    path = f"/open-apis/im/v1/messages?{urllib.parse.urlencode(params)}"
    resp = feishu_api(app_id, app_secret, "GET", path, api_base=api_base)
    data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
    raw_items = data.get("items")
    items = [it for it in raw_items if isinstance(it, dict)] if isinstance(raw_items, list) else []
    next_token = _str(data.get("page_token"))
    has_more = bool(data.get("has_more")) and bool(next_token)
    return items, next_token, has_more


def _parse_ts_ms(raw: str) -> int:
    """将飞书 10 位秒级或 13 位毫秒级时间戳统一为毫秒；非法输入返回 0。"""
    text = raw.strip()
    if not text or not text.isdigit():
        return 0
    val = int(text)
    if val <= 0:
        return 0
    return val * 1000 if val < 10_000_000_000 else val


def _escape_sender_brackets(name: str) -> str:
    return name.replace("[", "\\[").replace("]", "\\]")


def batch_get_user_names(
    app_id: str, app_secret: str, open_ids: list[str], *, api_base: str = DEFAULT_API_BASE
) -> dict[str, str]:
    uniq = [oid for oid in dict.fromkeys(open_ids) if oid][:50]
    if not uniq:
        return {}
    params: list[tuple[str, str]] = [("user_id_type", "open_id")]
    params.extend(("user_ids", oid) for oid in uniq)
    path = "/open-apis/contact/v3/users/batch?" + urllib.parse.urlencode(params)
    resp = feishu_api(app_id, app_secret, "GET", path, api_base=api_base)
    items = ((resp.get("data") or {}).get("items")) or []
    out: dict[str, str] = {}
    for item in items:
        if isinstance(item, dict) and item.get("open_id") and item.get("name"):
            out[str(item["open_id"])] = str(item["name"])
    return out


def get_chat_name(app_id: str, app_secret: str, chat_id: str, *, api_base: str = DEFAULT_API_BASE) -> str:
    resp = feishu_api(
        app_id,
        app_secret,
        "GET",
        f"/open-apis/im/v1/chats/{urllib.parse.quote(chat_id, safe='')}",
        api_base=api_base,
    )
    data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
    return str(data.get("name") or "").strip()


def add_reaction(
    app_id: str, app_secret: str, message_id: str, emoji_type: str = TYPING_EMOJI, *, api_base: str = DEFAULT_API_BASE
) -> str:
    path = f"/open-apis/im/v1/messages/{urllib.parse.quote(message_id, safe='')}/reactions"
    resp = feishu_api(app_id, app_secret, "POST", path, {"reaction_type": {"emoji_type": emoji_type}}, api_base=api_base)
    return str(((resp.get("data") or {}).get("reaction_id")) or "")


def delete_reaction(
    app_id: str, app_secret: str, message_id: str, reaction_id: str, *, api_base: str = DEFAULT_API_BASE
) -> None:
    path = (
        f"/open-apis/im/v1/messages/{urllib.parse.quote(message_id, safe='')}"
        f"/reactions/{urllib.parse.quote(reaction_id, safe='')}"
    )
    feishu_api(app_id, app_secret, "DELETE", path, api_base=api_base)


def list_reactions(
    app_id: str, app_secret: str, message_id: str, emoji_type: str = TYPING_EMOJI, *, api_base: str = DEFAULT_API_BASE
) -> list[dict[str, Any]]:
    base_path = f"/open-apis/im/v1/messages/{urllib.parse.quote(message_id, safe='')}/reactions"
    out: list[dict[str, Any]] = []
    page_token = ""
    for _ in range(10):
        params: dict[str, str] = {"page_size": "50"}
        if emoji_type:
            params["reaction_type"] = emoji_type
        if page_token:
            params["page_token"] = page_token
        resp = feishu_api(app_id, app_secret, "GET", f"{base_path}?{urllib.parse.urlencode(params)}", api_base=api_base)
        data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
        items = data.get("items") or []
        if isinstance(items, list):
            out.extend(it for it in items if isinstance(it, dict))
        if not data.get("has_more") or not data.get("page_token"):
            break
        page_token = str(data["page_token"])
    return out


# ---------------------------------------------------------------------------
# 入站内容翻译、@ 识别与媒体提取（ws_frame_decoder.go / content_flatten.go / card_content.go / inbound_enricher.go）
# ---------------------------------------------------------------------------

IMAGE_PLACEHOLDER = "[Image]"
FILE_PLACEHOLDER = "[File]"


@dataclass
class MediaSpec:
    message_id: str
    file_key: str
    res_type: str  # "image" | "file" | "bot_image"
    is_image: bool
    filename: str
    placeholder: str
    inline_index: int = 0
    origin: ce.MediaOrigin = "message"


def _mention_ids(m: dict[str, Any]) -> tuple[str, str]:
    raw_id = m.get("id")
    if isinstance(raw_id, dict):
        return _str(raw_id.get("open_id")), _str(raw_id.get("union_id"))
    if isinstance(raw_id, str):
        return raw_id, ""
    return "", ""


def is_bot_mention(mention: dict[str, Any], bot_open_id: str, bot_union_id: str = "") -> bool:
    """多机器人同群时 open_id 会在视角间反转（Multica MUL-2671），优先比较 union_id。"""
    m_open, m_union = _mention_ids(mention)
    if bot_union_id:
        return m_union == bot_union_id
    return bool(bot_open_id) and m_open == bot_open_id


def contains_mention(mentions: list[dict[str, Any]], bot_open_id: str, bot_union_id: str = "") -> bool:
    return any(is_bot_mention(m, bot_open_id, bot_union_id) for m in mentions if isinstance(m, dict))


def resolve_mentions(
    text: str,
    mentions: list[dict[str, Any]],
    bot_open_id: str,
    bot_union_id: str = "",
) -> str:
    """将 @_user_N 替换成真实 @姓名，或剥掉发给当前机器人的 @ 占位符。"""
    if not text or not mentions:
        return text
    valid = [m for m in mentions if isinstance(m, dict) and _str(m.get("key"))]
    if not valid:
        return text
    valid.sort(key=lambda m: len(_str(m.get("key"))), reverse=True)
    out: list[str] = []
    i = 0
    n = len(text)
    while i < n:
        matched: dict[str, Any] | None = None
        for m in valid:
            if text.startswith(_str(m["key"]), i):
                matched = m
                break
        if matched is None:
            out.append(text[i])
            i += 1
            continue
        key = _str(matched["key"])
        end = i + len(key)
        if is_bot_mention(matched, bot_open_id, bot_union_id):
            if end < n and text[end] == " ":
                end += 1
            elif out and out[-1] == " ":
                out.pop()
        elif _str(matched.get("name")):
            out.append("@" + _str(matched["name"]))
        else:
            out.append(key)
        i = end
    return "".join(out)


def _decode_post_doc(raw_content: str) -> tuple[str, list[list[dict[str, Any]]]]:
    try:
        payload = json_codec.loads(raw_content) if raw_content else {}
    except ValueError:
        return "", []
    if not isinstance(payload, dict):
        return "", []
    # 发送方偶发带locale包装 {"zh_cn": {"title": ..., "content": ...}}；兼容两种形态
    if "content" not in payload and "content_v2" not in payload:
        for val in payload.values():
            if isinstance(val, dict) and ("content" in val or "title" in val):
                payload = val
                break
    title = _str(payload.get("title"))
    paragraphs: list[list[dict[str, Any]]] = []
    for candidate in (payload.get("content"), payload.get("content_v2")):
        if isinstance(candidate, str) and candidate:
            try:
                candidate = json_codec.loads(candidate)
            except ValueError:
                continue
        if isinstance(candidate, list) and candidate:
            paragraphs = [[s for s in p if isinstance(s, dict)] for p in candidate if isinstance(p, list)]
            break
    seen: dict[str, dict[str, Any]] = {}
    for para in paragraphs:
        for span in para:
            if span.get("tag") in ("file", "media") and not span.get("is_folder") and _str(span.get("file_key")):
                seen.setdefault(_str(span["file_key"]), span)
    extra_files = payload.get("files") if isinstance(payload.get("files"), list) else []
    for f in extra_files:
        if not isinstance(f, dict) or f.get("is_folder") or not _str(f.get("file_key")):
            continue
        fkey = _str(f["file_key"])
        if fkey in seen:
            if not seen[fkey].get("file_name"):
                seen[fkey]["file_name"] = _str(f.get("file_name")) or _str(f.get("name"))
        else:
            span = {**f, "tag": "file"}
            paragraphs.append([span])
            seen[fkey] = span
    return title, paragraphs


def _span_file_placeholder(span: dict[str, Any]) -> str:
    name = _str(span.get("file_name")) or _str(span.get("name"))
    return f"[File: {name}]" if name else FILE_PLACEHOLDER


def _flatten_post(raw_content: str, message_id: str = "", origin: ce.MediaOrigin = "message") -> tuple[str, list[MediaSpec]]:
    title, paragraphs = _decode_post_doc(raw_content)
    lines: list[str] = []
    specs: list[MediaSpec] = []
    if title:
        lines.append(title)
    for para in paragraphs:
        parts: list[str] = []
        for s in para:
            tag = _str(s.get("tag"))
            if tag in ("text", "code_block"):
                if _str(s.get("text")):
                    parts.append(_str(s["text"]))
            elif tag == "a":
                txt, href = _str(s.get("text")), _str(s.get("href"))
                if txt and href:
                    parts.append(f"{txt} ({href})")
                elif txt or href:
                    parts.append(txt or href)
            elif tag == "at":
                uid, uname = _str(s.get("user_id")), _str(s.get("user_name"))
                if uid:
                    parts.append(uid)
                elif uname:
                    parts.append("@" + uname)
            elif tag == "img":
                key = _str(s.get("image_key"))
                if key:
                    parts.append(IMAGE_PLACEHOLDER)
                    specs.append(MediaSpec(message_id, key, "image", True, f"feishu-image-{len(specs) + 1}.png", IMAGE_PLACEHOLDER, origin=origin))
                else:
                    parts.append("[Image: unavailable]")
            elif tag == "file":
                if s.get("is_folder") or not _str(s.get("file_key")):
                    continue
                ph = _span_file_placeholder(s)
                name = _str(s.get("file_name")) or _str(s.get("name")) or "attachment"
                parts.append(ph)
                specs.append(MediaSpec(message_id, _str(s["file_key"]), "file", False, name, ph, origin=origin))
            elif tag == "media":
                key = _str(s.get("file_key"))
                if key and not s.get("is_folder"):
                    name = _str(s.get("file_name")) or _str(s.get("name")) or "video.mp4"
                    parts.append("[Video]")
                    specs.append(MediaSpec(message_id, key, "file", False, name, "[Video]", origin=origin))
                else:
                    parts.append("[Video: unavailable]")
            elif tag == "hr":
                parts.append("---")
            elif tag == "emotion":
                pass
            elif _str(s.get("text")):
                parts.append(_str(s["text"]))
        lines.append(" ".join(parts))
    return "\n".join(lines).rstrip("\n"), specs


_CARD_CONTROLS = {
    "button", "overflow", "select_static", "multi_select_static", "select_person",
    "multi_select_person", "date_picker", "picker_time", "picker_datetime", "input", "checker",
}
_CARD_IMAGE_RE = re.compile(r"!\[([^\]\n]*)\]\((img_[A-Za-z0-9_-]+)\)")


def _flatten_card_content(raw_content: str, message_id: str = "", origin: ce.MediaOrigin = "quote") -> tuple[str, list[MediaSpec]]:
    try:
        root = json_codec.loads(raw_content) if raw_content else None
    except ValueError:
        return "", []
    if not isinstance(root, dict):
        return "", []
    lines: list[str] = []
    specs: list[MediaSpec] = []

    def add(line: str) -> None:
        line = line.strip()
        if line:
            lines.append(line)

    def image_marker(key: str, label: str = "") -> str:
        ph = IMAGE_PLACEHOLDER if not label else f"[Image: {label}]"
        specs.append(MediaSpec(message_id, key, "bot_image", True, f"feishu-card-{len(specs) + 1}.png", ph, origin=origin))
        return ph

    def walk(node: Any) -> None:
        if isinstance(node, list):
            for item in node:
                if isinstance(item, list):
                    sub: list[str] = []
                    for span in item:
                        prev_len = len(lines)
                        walk(span)
                        if len(lines) > prev_len:
                            sub.extend(lines[prev_len:])
                            del lines[prev_len:]
                    if sub:
                        add(" ".join(sub))
                else:
                    walk(item)
            return
        if not isinstance(node, dict):
            return
        tag = _str(node.get("tag"))
        if tag in ("markdown", "lark_md"):
            md = _str(node.get("content"))
            md = _CARD_IMAGE_RE.sub(lambda m: image_marker(m.group(2), m.group(1)), md)
            add(md)
            return
        if tag == "plain_text":
            add(_str(node.get("content")))
            return
        if tag == "text":
            add(_str(node.get("text")))
            return
        if tag == "a":
            txt, href = _str(node.get("text")), _str(node.get("href"))
            add(f"{txt} ({href})" if txt and href else (txt or href))
            return
        if tag == "at":
            if _str(node.get("user_name")):
                add("@" + _str(node["user_name"]))
            return
        if tag in ("img", "image"):
            key = _str(node.get("img_key")) or _str(node.get("image_key"))
            if key:
                add(image_marker(key))
            return
        if tag == "hr":
            add("---")
            return
        if tag in _CARD_CONTROLS:
            return
        for k, v in node.items():
            if k in ("config", "fallback") or str(k).startswith("i18n_"):
                continue
            walk(v)

    if _str(root.get("title")):
        add(_str(root["title"]))
    walk(root)
    return "\n".join(lines), specs


def _assign_inline_indices(
    body: str,
    specs: list[MediaSpec],
    *,
    initial_counts: dict[str, int] | None = None,
) -> None:
    """为 context+text 里的占位符依次标出出现序号，供 channel_engine._compose_input 精确定位。"""
    counts: dict[str, int] = dict(initial_counts or {})
    for spec in specs:
        idx = counts.get(spec.placeholder, 0)
        spec.inline_index = idx
        counts[spec.placeholder] = idx + 1


def flatten_message(
    msg_type: str,
    raw_content: str,
    message_id: str = "",
    origin: ce.MediaOrigin = "message",
) -> tuple[str, list[MediaSpec]]:
    if msg_type == "text":
        try:
            doc = json_codec.loads(raw_content) if raw_content else {}
        except ValueError:
            return "", []
        return (_str(doc.get("text")) if isinstance(doc, dict) else ""), []
    if msg_type == "post":
        return _flatten_post(raw_content, message_id, origin)
    if msg_type == "image":
        try:
            doc = json_codec.loads(raw_content) if raw_content else {}
        except ValueError:
            doc = {}
        key = _str(doc.get("image_key")) if isinstance(doc, dict) else ""
        specs = [MediaSpec(message_id, key, "image", True, "feishu-image.png", IMAGE_PLACEHOLDER, origin=origin)] if key else []
        return IMAGE_PLACEHOLDER, specs
    if msg_type == "file":
        try:
            doc = json_codec.loads(raw_content) if raw_content else {}
        except ValueError:
            doc = {}
        key = _str(doc.get("file_key")) if isinstance(doc, dict) else ""
        name = (_str(doc.get("file_name")) if isinstance(doc, dict) else "") or "attachment"
        ph = f"[File: {name}]" if isinstance(doc, dict) and _str(doc.get("file_name")) else FILE_PLACEHOLDER
        specs = [MediaSpec(message_id, key, "file", False, name, ph, origin=origin)] if key else []
        return ph, specs
    if msg_type == "audio":
        return "[Audio]", []
    if msg_type in ("media", "video"):
        try:
            doc = json_codec.loads(raw_content) if raw_content else {}
        except ValueError:
            doc = {}
        key = _str(doc.get("file_key")) if isinstance(doc, dict) else ""
        name = (_str(doc.get("file_name")) if isinstance(doc, dict) else "") or "video.mp4"
        specs = [MediaSpec(message_id, key, "file", False, name, "[Video]", origin=origin)] if key else []
        return "[Video]", specs
    if msg_type == "sticker":
        return "[Sticker]", []
    if msg_type == "interactive":
        text, specs = _flatten_card_content(raw_content, message_id, origin)
        return (text or "[interactive card]"), specs
    if msg_type == "share_chat":
        return "[Shared Chat]", []
    if msg_type == "share_user":
        return "[Shared User Card]", []
    if msg_type == "system":
        return "[System Message]", []
    if msg_type == "merge_forward":
        return "[forwarded messages]", []
    return "", []


@dataclass
class DecodedEvent:
    msg: ce.InboundMessage
    media: list[MediaSpec] = field(default_factory=list)
    msg_type: str = ""
    raw_content: str = ""
    parent_id: str = ""
    root_id: str = ""


def peek_event_type(payload: bytes) -> str:
    if not payload:
        return ""
    try:
        env = json_codec.loads(payload)
    except ValueError:
        return ""
    if not isinstance(env, dict):
        return ""
    header = env.get("header") if isinstance(env.get("header"), dict) else {}
    return _str(header.get("event_type"))


def decode_event(
    payload: bytes,
    installation_id: str,
    bot_open_id: str,
    bot_union_id: str = "",
) -> DecodedEvent | None:
    """将飞书 Data Frame 的 JSON 解码为 DecodedEvent；非目标事件或机器人自身消息返回 None。"""
    if not payload:
        return None
    env = json_codec.loads(payload)
    if not isinstance(env, dict):
        raise ValueError("feishu event envelope must be an object")
    env_type = _str(env.get("type"))
    if env_type and env_type != "event_callback":
        return None
    header = env.get("header") if isinstance(env.get("header"), dict) else {}
    if _str(header.get("event_type")) != "im.message.receive_v1":
        return None
    event = env.get("event")
    if not isinstance(event, dict):
        raise ValueError("feishu im.message.receive_v1 missing event payload")

    sender = event.get("sender") if isinstance(event.get("sender"), dict) else {}
    if _str(sender.get("sender_type")) == "app":
        return None
    sender_id_obj = sender.get("sender_id") if isinstance(sender.get("sender_id"), dict) else {}
    sender_open_id = _str(sender_id_obj.get("open_id"))
    message = event.get("message") if isinstance(event.get("message"), dict) else {}
    message_id = _str(message.get("message_id"))
    chat_id = _str(message.get("chat_id"))
    raw_chat_type = _str(message.get("chat_type")).lower()
    chat_type = ce.GROUP if raw_chat_type in ("group", "topic_group") else ce.P2P
    if not message_id or not chat_id or not sender_open_id:
        return None

    msg_type = _str(message.get("message_type"))
    raw_content = _str(message.get("content"))
    mentions = [m for m in (message.get("mentions") or []) if isinstance(m, dict)]
    addressed = True if chat_type == ce.P2P else contains_mention(mentions, bot_open_id, bot_union_id)

    text, media = flatten_message(msg_type, raw_content, message_id=message_id, origin="message")
    if msg_type in ("text", "post"):
        text = resolve_mentions(text, mentions, bot_open_id, bot_union_id)
    text = text.strip()

    msg = ce.InboundMessage(
        installation_id=installation_id,
        message_id=message_id,
        chat_id=chat_id,
        chat_type=chat_type,
        sender_id=sender_open_id,
        text=text,
        command_text=text,
        thread_id=_str(message.get("thread_id")),
        addressed_to_bot=addressed,
        current_text=text,
        extra={
            "create_time": _str(message.get("create_time")),
            "app_id": _str(header.get("app_id")),
            "root_id": _str(message.get("root_id")),
        },
    )
    return DecodedEvent(
        msg=msg,
        media=media,
        msg_type=msg_type,
        raw_content=raw_content,
        parent_id=_str(message.get("parent_id")),
        root_id=_str(message.get("root_id")),
    )


def enrich_inbound(
    decoded: DecodedEvent,
    app_id: str,
    app_secret: str,
    *,
    api_base: str = DEFAULT_API_BASE,
    in_active_thread: bool = False,
) -> None:
    """补充近期群聊、引用消息（parent_id）、合并转发（merge_forward）、发送人名称与群名，在排队工人线程中执行。"""
    msg = decoded.msg
    # 若只是没 @ 机器人的普通群聊且不在活跃话题内，不值得浪费开放平台请求
    if msg.chat_type == ce.GROUP and not msg.addressed_to_bot and not in_active_thread:
        return

    quoted_items: list[dict[str, Any]] = []
    forward_items: list[dict[str, Any]] = []
    recent_items: list[dict[str, Any]] = []
    # 飞书话题内每条普通回复都会默认把 parent_id / root_id 指向根消息；活跃话题的首条根消息已在对话上下文中，
    # 不重复拉取引用（避免每轮重复注入首条消息及附件，并保证话题内裸发 /new、/clear 正常生效）。
    skip_thread_root_quote = bool(
        in_active_thread
        and msg.thread_id
        and decoded.parent_id
        and decoded.root_id
        and decoded.parent_id == decoded.root_id
    )

    if decoded.parent_id and not skip_thread_root_quote:
        try:
            quoted_items = get_message_items(app_id, app_secret, decoded.parent_id, api_base=api_base)
        except Exception as error:  # noqa: BLE001
            log.warning("feishu enrich: get parent message %s failed: %s", decoded.parent_id, error)

    if decoded.msg_type == "merge_forward":
        try:
            forward_items = get_message_items(app_id, app_secret, msg.message_id, api_base=api_base)
        except Exception as error:  # noqa: BLE001
            log.warning("feishu enrich: get merge_forward %s failed: %s", msg.message_id, error)

    cmd_text = msg.command_text or msg.text
    is_new_or_clear = ce.parse_control_command(cmd_text) is not None
    is_help_or_archive = ce.is_help_command(cmd_text) or ce.is_archive_command(cmd_text)
    is_issue_cmd = ce.parse_issue_command(cmd_text) is not None
    is_bare_at = (
        not cmd_text.strip()
        and not decoded.parent_id
        and decoded.msg_type != "merge_forward"
        and not decoded.media
    )
    should_fetch_recent = (
        msg.chat_type == ce.GROUP
        and msg.addressed_to_bot
        and not in_active_thread
        and not is_new_or_clear
        and not is_help_or_archive
        and not is_issue_cmd
        and not is_bare_at
    )
    if should_fetch_recent:
        try:
            raw_recent, _, _ = list_messages(
                app_id,
                app_secret,
                msg.thread_id or msg.chat_id,
                container_id_type="thread" if msg.thread_id else "chat",
                sort_type="ByCreateTimeDesc",
                page_size=RECENT_SCAN_SIZE,
                api_base=api_base,
            )
            cur_ts_ms = _parse_ts_ms(str(msg.extra.get("create_time") or ""))
            skip_ids = {msg.message_id, decoded.parent_id}
            for item in raw_recent:
                if item.get("deleted") or _str(item.get("msg_type")) == "system":
                    continue
                mid = _str(item.get("message_id"))
                if not mid or mid in skip_ids:
                    continue
                item_ts_ms = _parse_ts_ms(_str(item.get("create_time")))
                if cur_ts_ms > 0 and item_ts_ms > cur_ts_ms:
                    continue
                recent_items.append(item)
        except Exception as error:  # noqa: BLE001
            log.info("feishu enrich: list recent messages failed for %s: %s", msg.chat_id, error)

    # 收集需要解析名字的 open_id（触发人 + 近期群聊 + 被引用/转发消息的发送者）
    open_ids = [msg.sender_id]
    for item in (*quoted_items, *forward_items, *recent_items):
        s = item.get("sender") if isinstance(item.get("sender"), dict) else {}
        if _str(s.get("sender_type")) != "app" and _str(s.get("id")):
            open_ids.append(_str(s["id"]))
    names: dict[str, str] = {}
    try:
        names = batch_get_user_names(app_id, app_secret, open_ids, api_base=api_base)
    except Exception as error:  # noqa: BLE001
        log.debug("feishu enrich: batch_get_user_names failed: %s", error)
    if names.get(msg.sender_id):
        msg.sender_name = names[msg.sender_id]

    if msg.chat_type == ce.GROUP:
        try:
            title = get_chat_name(app_id, app_secret, msg.chat_id, api_base=api_base)
            if title:
                msg.extra["conversation_title"] = title
        except Exception as error:  # noqa: BLE001
            log.debug("feishu enrich: get_chat_name failed for %s: %s", msg.chat_id, error)

    context_blocks: list[str] = []
    recent_block = ""
    selected_recent_media: list[MediaSpec] = []
    context_media: list[MediaSpec] = []

    def label_for(item: dict[str, Any], index_map: dict[str, str]) -> str:
        s = item.get("sender") if isinstance(item.get("sender"), dict) else {}
        if _str(s.get("sender_type")) == "app":
            return "Bot"
        sid = _str(s.get("id"))
        if sid in names:
            return names[sid]
        for mn in (item.get("mentions") or []):
            if isinstance(mn, dict) and _str(mn.get("id")) == sid and _str(mn.get("name")):
                return _str(mn["name"])
        if sid not in index_map:
            index_map[sid] = f"User {len(index_map) + 1}"
        return index_map[sid]

    speaker_fallback: dict[str, str] = {}

    if decoded.parent_id and not skip_thread_root_quote:
        if quoted_items:
            q_item = quoted_items[0]
            q_mid = _str(q_item.get("message_id")) or decoded.parent_id
            q_type = _str(q_item.get("msg_type"))
            q_raw = _str((q_item.get("body") or {}).get("content")) if isinstance(q_item.get("body"), dict) else ""
            if q_item.get("deleted"):
                q_body, q_specs = "[deleted message]", []
            else:
                q_body, q_specs = flatten_message(q_type, q_raw, message_id=q_mid, origin="quote")
                if q_type in ("text", "post"):
                    q_body = resolve_mentions(
                        q_body,
                        [m for m in (q_item.get("mentions") or []) if isinstance(m, dict)],
                        "",
                        "",
                    )
            q_sender = label_for(q_item, speaker_fallback)
            block = ce.format_quoted(q_sender, q_body or "[unable to fetch]")
            if block:
                context_blocks.append(block)
            context_media.extend(q_specs)
        else:
            context_blocks.append(ce.format_quoted("", "[quoted message unavailable]"))
        msg.has_selected_context = True

    if decoded.msg_type == "merge_forward" and forward_items:
        children = [it for it in forward_items if _str(it.get("message_id")) != msg.message_id][:100]
        if children:
            fwd_lines: list[str] = []
            for child in children:
                c_mid = _str(child.get("message_id")) or msg.message_id
                c_type = _str(child.get("msg_type"))
                c_raw = _str((child.get("body") or {}).get("content")) if isinstance(child.get("body"), dict) else ""
                c_body, c_specs = flatten_message(c_type, c_raw, message_id=c_mid, origin="quote")
                if c_type in ("text", "post"):
                    c_body = resolve_mentions(
                        c_body,
                        [m for m in (child.get("mentions") or []) if isinstance(m, dict)],
                        "",
                        "",
                    )
                fwd_lines.append(f"[{label_for(child, speaker_fallback)}]: {c_body or '[empty message]'}")
                context_media.extend(c_specs)
            context_blocks.append("<forwarded_messages>\n" + "\n".join(fwd_lines) + "\n</forwarded_messages>")
            msg.has_selected_context = True

    if recent_items:
        # 飞书 ByCreateTimeDesc 返回新->旧；挑选最近 N 条非空消息后恢复为旧->新顺序
        picked_entries: list[tuple[str, str, list[MediaSpec]]] = []
        for item in recent_items:
            r_mid = _str(item.get("message_id"))
            r_type = _str(item.get("msg_type"))
            r_raw = _str((item.get("body") or {}).get("content")) if isinstance(item.get("body"), dict) else ""
            r_body, r_specs = flatten_message(r_type, r_raw, message_id=r_mid, origin="recent")
            if r_type in ("text", "post"):
                r_body = resolve_mentions(
                    r_body,
                    [m for m in (item.get("mentions") or []) if isinstance(m, dict)],
                    "",
                    "",
                )
            r_body = r_body.strip()
            if not r_body:
                continue
            if len(r_body) > MAX_RECENT_TEXT_CHARS:
                r_body = r_body[:MAX_RECENT_TEXT_CHARS] + "…"
            kept_specs = [s for s in r_specs if s.is_image][: r_body.count(IMAGE_PLACEHOLDER)]
            picked_entries.append((label_for(item, speaker_fallback), r_body, kept_specs))
            if len(picked_entries) >= RECENT_CONTEXT_SIZE:
                break
        picked_entries.reverse()
        if picked_entries:
            recent_image_budget = min(
                MAX_RECENT_IMAGES,
                max(0, MAX_INBOUND_MEDIA_ITEMS - len(context_media) - len(decoded.media)),
            )
            selected_spec_ids: set[int] = set()
            for _, _, entry_specs in reversed(picked_entries):
                for spec in reversed(entry_specs):
                    if len(selected_spec_ids) >= recent_image_budget:
                        break
                    selected_spec_ids.add(id(spec))
                if len(selected_spec_ids) >= recent_image_budget:
                    break

            recent_out = f'<recent_context count="{len(picked_entries)}">'
            for sender_label, r_body, entry_specs in picked_entries:
                safe_sender = _escape_sender_brackets(" ".join(sender_label.split()))
                line_prefix = f"\n[{safe_sender}]: "
                offset = (recent_out + line_prefix).count(IMAGE_PLACEHOLDER)
                for idx, spec in enumerate(entry_specs):
                    if id(spec) in selected_spec_ids:
                        spec.inline_index = offset + idx
                        selected_recent_media.append(spec)
                recent_out += line_prefix + r_body
            recent_block = recent_out + "\n</recent_context>"
            context_blocks.insert(0, recent_block)

    if context_blocks:
        msg.context = "\n\n".join(context_blocks)

    tail_media = context_media + decoded.media
    if tail_media:
        combined_body = (msg.context.strip() + "\n\n" if msg.context.strip() else "") + msg.text
        initial_counts: dict[str, int] = {}
        if recent_block:
            for spec in tail_media:
                if spec.placeholder not in initial_counts:
                    initial_counts[spec.placeholder] = recent_block.count(spec.placeholder)
        _assign_inline_indices(combined_body, tail_media, initial_counts=initial_counts)
    if selected_recent_media or tail_media:
        decoded.media = selected_recent_media + tail_media


def sniff_mime(data: bytes, fallback: str = "application/octet-stream") -> str:
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if len(data) >= 14 and data[:4] == b"RIFF" and data[8:14] == b"WEBPVP":
        return "image/webp"
    if data.startswith(b"BM"):
        return "image/bmp"
    return fallback


def load_media_specs(
    app_id: str,
    app_secret: str,
    specs: list[MediaSpec],
    *,
    api_base: str = DEFAULT_API_BASE,
) -> list[ce.Media]:
    if not specs:
        return []
    targets = specs[:MAX_INBOUND_MEDIA_ITEMS]
    deadline = getattr(_JOB, "deadline", None)

    def fetch_one(spec: MediaSpec) -> ce.Media | None:
        _JOB.deadline = deadline
        try:
            data, content_type, hdr_name = download_resource(
                app_id, app_secret, spec.message_id, spec.file_key, spec.res_type, api_base=api_base
            )
        except Exception as error:  # noqa: BLE001
            log.warning("feishu: media resolve skipped for %s (%s): %s", spec.message_id, spec.file_key, error)
            return None
        if not data or len(data) > MAX_INBOUND_MEDIA_BYTES:
            return None
        if spec.is_image:
            content_type = sniff_mime(data[:64], content_type)
            if not content_type.startswith("image/"):
                content_type = "image/png"
        elif content_type == "application/octet-stream":
            guessed = mimetypes.guess_type(hdr_name or spec.filename)[0]
            if guessed:
                content_type = guessed
        filename = hdr_name or spec.filename
        if spec.is_image and "." not in posixpath.basename(filename):
            filename += mimetypes.guess_extension(content_type) or ".png"
        return ce.Media(
            filename=filename,
            content_type=content_type,
            data=data,
            placeholder=spec.placeholder,
            inline_index=spec.inline_index,
            origin=spec.origin,
        )

    with ThreadPoolExecutor(max_workers=MEDIA_FETCH_CONCURRENCY) as pool:
        return [m for m in pool.map(fetch_one, targets) if m is not None]


# ---------------------------------------------------------------------------
# 出站格式与发消息（Multica markdown_detect.go / markdown_images.go / mention.go / outbound.go）
# ---------------------------------------------------------------------------

_MARKDOWN_PATTERNS = (
    re.compile(r"(?m)^#{1,6}[ \t]"),
    re.compile(r"(?m)^[ \t]*[-*+][ \t]"),
    re.compile(r"(?m)^[ \t]*\d+\.[ \t]"),
    re.compile(r"(?m)^>[ \t]"),
    re.compile(r"(?m)^[ \t]*(?:---|\*\*\*|___)[ \t]*$"),
    re.compile(r"\*\*[^*\n]+\*\*"),
    re.compile(r"__[^_\n]+__"),
    re.compile(r"(?m)^[ \t]*\|.+\|[ \t]*$"),
    re.compile(r"\[[^\]\n]+\]\([^)\n]+\)"),
)


def contains_markdown(text: str) -> bool:
    if not text:
        return False
    if "```" in text:
        return True
    # 扫描行内成对反引号
    seen: set[int] = set()
    i = 0
    n = len(text)
    while i < n:
        pos = text.find("`", i)
        if pos < 0:
            break
        end = pos + 1
        while end < n and text[end] == "`":
            end += 1
        length = end - pos
        if length in seen:
            return True
        seen.add(length)
        i = end
    return any(p.search(text) for p in _MARKDOWN_PATTERNS)


_MD_EXTERNAL_IMAGE_RE = re.compile(r"!\[([^\]\n]*)\]\(([^)\n]+)\)")


def markdown_image_links(markdown: str) -> str:
    """飞书卡片把 ![alt](dest) 的 dest 当 image_key；外链图片改成普通链接以免渲染失败（Multica markdown_images.go）。"""
    out: list[str] = []
    in_fence = False
    for line in markdown.split("\n"):
        if line.lstrip(" \t").startswith("```"):
            in_fence = not in_fence
            out.append(line)
            continue
        if in_fence:
            out.append(line)
            continue
        # 避开反引号行内代码片段
        segs = re.split(r"(`+[^`]+`+)", line)
        for idx in range(0, len(segs), 2):
            segs[idx] = _MD_EXTERNAL_IMAGE_RE.sub(
                lambda m: m.group(0) if m.group(2).startswith("img_") else f"[{m.group(1)}]({m.group(2)})",
                segs[idx],
            )
        out.append("".join(segs))
    return "\n".join(out)


def safe_mention_open_id(open_id: str) -> str:
    if not open_id or any(ch in open_id for ch in "<>\"'`\\ \t\r\n"):
        return ""
    return open_id


def prepend_text_mention(open_id: str, body: str) -> str:
    uid = safe_mention_open_id(open_id)
    return f'<at user_id="{uid}"></at> {body}' if uid else body


def prepend_markdown_mention(open_id: str, body: str) -> str:
    uid = safe_mention_open_id(open_id)
    return f"<at id={uid}></at> {body}" if uid else body


def markdown_card_json(markdown: str) -> str:
    return json_codec.dump_text(
        {
            "schema": "2.0",
            "config": {"update_multi": True},
            "body": {"elements": [{"tag": "markdown", "content": markdown_image_links(markdown)}]},
        }
    )


def status_card_json(engine_label: str, state: str, *, detail: str = "") -> str:
    label = (engine_label or "Beatrice").strip()
    if state == "running":
        title = f"⏳ {label} · 运行中…"
        template = "blue"
        body = detail or "正在处理请求，请稍候…"
    elif state == "completed":
        title = f"✅ {label} · 运行结束"
        template = "green"
        body = detail or "已完成回复。"
    else:
        title = f"❌ {label} · 运行失败"
        template = "red"
        body = detail or "运行未能完成，请重试。"
    return json_codec.dump_text(
        {
            "schema": "2.0",
            "config": {"update_multi": True},
            "header": {
                "title": {"tag": "plain_text", "content": title},
                "template": template,
            },
            "body": {"elements": [{"tag": "markdown", "content": body}]},
        }
    )


def patch_message_card(
    app_id: str,
    app_secret: str,
    message_id: str,
    content: str,
    *,
    api_base: str = DEFAULT_API_BASE,
) -> None:
    path = f"/open-apis/im/v1/messages/{urllib.parse.quote(message_id, safe='')}"
    feishu_api(app_id, app_secret, "PATCH", path, {"content": content}, api_base=api_base)


MARKDOWN_BYTE_BUDGET = 16000
TEXT_CHAR_BUDGET = 3800
_FENCE_CLOSE = "\n```"


def _chunk_markdown(body: str, budget: int = MARKDOWN_BYTE_BUDGET) -> list[str]:
    if len(body.encode("utf-8")) <= budget:
        return [body]
    chunks: list[str] = []
    cur: list[str] = []
    fence_open = False
    fence_info = ""

    def flush(reopen: bool) -> None:
        if not cur:
            return
        txt = "".join(cur)
        if fence_open:
            txt += _FENCE_CLOSE
        if any(ln.strip() and not ln.strip().startswith("```") for ln in txt.split("\n")):
            chunks.append(txt)
        cur.clear()
        if reopen and fence_open:
            cur.append(fence_info + "\n")

    lines = body.split("\n")
    lines = [ln + "\n" for ln in lines[:-1]] + ([lines[-1]] if lines[-1] else [])
    for line in lines:
        if len(line.encode("utf-8")) > budget - len(_FENCE_CLOSE):
            flush(True)
            for piece in ce.split_text(line, max(budget // 4, 256)):
                if fence_open:
                    piece = f"{fence_info}\n{piece}{_FENCE_CLOSE}"
                chunks.append(piece)
            continue
        if len("".join(cur).encode("utf-8")) + len(line.encode("utf-8")) > budget - len(_FENCE_CLOSE):
            flush(True)
        if line.lstrip(" \t").startswith("```"):
            if fence_open:
                fence_open, fence_info = False, ""
            else:
                fence_open = True
                fence = line.rstrip("\r\n")
                fence_info = "```" if len(fence.encode("utf-8")) > 128 else fence
        cur.append(line)
    flush(False)
    return chunks or [body]


def _outbound_request(
    chat_id: str,
    msg_type: str,
    content: str,
    *,
    reply_to: str = "",
    in_thread: bool = False,
    receive_id_type: str = "chat_id",
) -> tuple[str, dict[str, Any]]:
    if reply_to:
        return (
            f"/open-apis/im/v1/messages/{urllib.parse.quote(reply_to, safe='')}/reply",
            {"msg_type": msg_type, "content": content, "reply_in_thread": bool(in_thread)},
        )
    q = urllib.parse.urlencode({"receive_id_type": receive_id_type})
    return (
        f"/open-apis/im/v1/messages?{q}",
        {"receive_id": chat_id, "msg_type": msg_type, "content": content},
    )


def _send_with_reply_fallback(
    app_id: str,
    app_secret: str,
    chat_id: str,
    msg_type: str,
    content: str,
    *,
    reply_to: str = "",
    in_thread: bool = False,
    receive_id_type: str = "chat_id",
    api_base: str = DEFAULT_API_BASE,
) -> tuple[str, str, str]:
    """发消息；仅当原消息被撤回/不可见/群不支持话题回复（明确的 Feishu 错误码）时降级成直接发进会话。"""
    path, body = _outbound_request(
        chat_id, msg_type, content, reply_to=reply_to, in_thread=in_thread, receive_id_type=receive_id_type
    )
    try:
        resp = feishu_api(app_id, app_secret, "POST", path, body, api_base=api_base)
        data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
        return str(data.get("message_id") or ""), reply_to, str(data.get("thread_id") or "")
    except ApiError as error:
        if reply_to and error.code in THREAD_REPLY_UNSUPPORTED_CODES:
            log.warning("feishu: reply target %s unusable (code=%s), falling back to chat send", reply_to, error.code)
            fb_path, fb_body = _outbound_request(chat_id, msg_type, content, receive_id_type=receive_id_type)
            resp = feishu_api(app_id, app_secret, "POST", fb_path, fb_body, api_base=api_base)
            data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
            return str(data.get("message_id") or ""), "", ""
        raise


# ---------------------------------------------------------------------------
# 按会话顺序排队（dispatch.go）
# ---------------------------------------------------------------------------

MAX_DISPATCH_WORKERS = 8
MAX_DISPATCH_QUEUE_DEPTH = 256
MAX_DISPATCH_PENDING = 2048


class Dispatcher:
    """同一个会话的消息按到达顺序一条条处理，不同会话最多 8 路并行；队列跨重连保留。"""

    def __init__(self, handle: Callable[[dict[str, Any]], None]) -> None:
        self.handle = handle
        self._queues: dict[str, deque[dict[str, Any]]] = {}
        self._lock = threading.Condition()
        self._sem = threading.BoundedSemaphore(MAX_DISPATCH_WORKERS)
        self._pending = 0
        self.closed = False

    def drain_and_close(self, timeout: float) -> bool:
        with self._lock:
            self.closed = True
            return self._lock.wait_for(lambda: self._pending == 0, timeout)

    def enqueue(self, key: str, job: dict[str, Any]) -> bool:
        with self._lock:
            if self.closed:
                return False
            if self._pending >= MAX_DISPATCH_PENDING:
                log.warning("feishu dispatch: queue full, dropping event")
                return False
            q = self._queues.get(key)
            if q is not None and len(q) >= MAX_DISPATCH_QUEUE_DEPTH:
                log.warning("feishu dispatch: chat %s queue full, dropping event", key)
                return False
            start = q is None
            if start:
                q = self._queues[key] = deque()
            q.append(job)
            self._pending += 1
        if start:
            threading.Thread(target=self._drain, args=(key,), name="feishu-dispatch", daemon=True).start()
        return True

    def _drain(self, key: str) -> None:
        while True:
            with self._lock:
                q = self._queues[key]
                if not q:
                    del self._queues[key]
                    return
                job = q.popleft()
            with self._sem:
                _JOB.deadline = time.monotonic() + JOB_TIMEOUT_SEC
                try:
                    self.handle(job)
                except Exception:  # noqa: BLE001
                    log.exception("feishu dispatch: job failed")
                finally:
                    _JOB.deadline = None
            with self._lock:
                self._pending -= 1
                self._lock.notify_all()


@dataclass
class _Slot:
    dispatcher: Dispatcher
    current: "FeishuChannel | None" = None


_SLOTS: dict[str, _Slot] = {}
_SLOTS_LOCK = threading.Lock()
_STATUS_CARDS: dict[tuple[str, str], tuple[str, str]] = {}
_STATUS_CARDS_LOCK = threading.Lock()


def _slot(channel: "FeishuChannel") -> _Slot:
    with _SLOTS_LOCK:
        slot = _SLOTS.get(channel.app_key)
        if slot is None or slot.dispatcher.closed:
            slot = _SLOTS[channel.app_key] = _Slot(Dispatcher(lambda job: slot.current and slot.current.run_inbound(job)))
        slot.current = channel
        return slot


DISPATCH_DRAIN_TIMEOUT_SEC = 30.0


def _release_slot(channel: "FeishuChannel") -> None:
    slot = channel.slot
    if slot is None or slot.current is not channel:
        return

    def drain() -> None:
        if not slot.dispatcher.drain_and_close(DISPATCH_DRAIN_TIMEOUT_SEC):
            log.warning("feishu: dispatcher drain for %s timed out", channel.info.id)
        with _SLOTS_LOCK:
            if _SLOTS.get(channel.app_key) is slot and slot.current is channel:
                del _SLOTS[channel.app_key]

    threading.Thread(target=drain, name="feishu-drain", daemon=True).start()


# ---------------------------------------------------------------------------
# 连接与收发（FeishuChannel）
# ---------------------------------------------------------------------------

ATTACHMENT_NOTICE_TEXT = "⚠️ 这条回复里有文件没能发到飞书，可以在 Beatrice 的对话里查看。"


class FeishuChannel:
    issue_results = True
    auto_group_threads = True

    def __init__(self, info: ce.InstallationInfo, handler: Callable[[ce.InboundMessage], ce.Result] | None) -> None:
        self.info = info
        self.handler = handler
        self.app_key = str(info.config.get("app_key") or info.config.get("app_id") or "")
        self.app_secret = str(info.secrets.get("app_secret") or "")
        self.api_base = _api_base(info.config)
        self.bot_open_id = str(info.config.get("bot_open_id") or "")
        self.bot_union_id = str(info.config.get("bot_union_id") or "")
        self.bot_name = str(info.config.get("bot_name") or "")
        self.slot = _slot(self) if handler is not None else None
        self._reactions: dict[str, str] = {}
        self._reaction_lock = threading.Lock()
        self._assembler = ChunkAssembler()

    # ---- 发 ----

    def send(self, out: ce.OutboundMessage) -> str:
        if out.direct_user_id:
            if not out.text:
                return ""
            mid, _, _ = _send_with_reply_fallback(
                self.app_key,
                self.app_secret,
                out.direct_user_id,
                "interactive",
                markdown_card_json(out.text),
                receive_id_type="open_id",
                api_base=self.api_base,
            )
            return mid

        if not out.text:
            return ""
        if not out.chat_id:
            raise RuntimeError("feishu: send missing chat_id")

        use_markdown = contains_markdown(out.text)
        mention_id = out.sender_id if (out.chat_type == ce.GROUP and (out.sender_name or out.result)) else ""
        reply_to = out.reply_to
        in_thread = bool(out.thread_id) or (out.chat_type == ce.GROUP and bool(reply_to) and bool(out.route_id))
        last_mid = ""

        chunks = _chunk_markdown(out.text) if use_markdown else ce.split_text(out.text, TEXT_CHAR_BUDGET)
        for idx, chunk in enumerate(chunks):
            if idx == 0 and mention_id:
                chunk = prepend_markdown_mention(mention_id, chunk) if use_markdown else prepend_text_mention(mention_id, chunk)
            if use_markdown:
                msg_type, content = "interactive", markdown_card_json(chunk)
            else:
                msg_type, content = "text", json_codec.dump_text({"text": chunk})
            mid, used_reply, opened_tid = _send_with_reply_fallback(
                self.app_key,
                self.app_secret,
                out.chat_id,
                msg_type,
                content,
                reply_to=reply_to,
                in_thread=in_thread,
                api_base=self.api_base,
            )
            if opened_tid and not out.opened_thread_id:
                out.opened_thread_id = opened_tid
            last_mid = mid or last_mid
            reply_to = "" if not used_reply else reply_to
        return last_mid

    def send_files(self, out: ce.OutboundMessage, files: list[ce.FileRef], read: Callable[[str], bytes]) -> None:
        reply_to = out.reply_to
        in_thread = bool(out.thread_id) or (out.chat_type == ce.GROUP and bool(reply_to) and bool(out.route_id))
        failed = False
        for f in files:
            try:
                if f.size_bytes > FILE_UPLOAD_MAX_BYTES:
                    raise ValueError(f"file exceeds {FILE_UPLOAD_MAX_BYTES} bytes")
                data = read(f.blob_id)
                if not data or len(data) > FILE_UPLOAD_MAX_BYTES:
                    raise ValueError("invalid attachment size")
                is_img = (f.content_type or "").startswith("image/") and len(data) <= IMAGE_UPLOAD_MAX_BYTES
                if is_img:
                    try:
                        img_key = upload_image(self.app_key, self.app_secret, f.filename, data, api_base=self.api_base)
                        content = json_codec.dump_text({"image_key": img_key})
                        _, used_reply, _ = _send_with_reply_fallback(
                            self.app_key,
                            self.app_secret,
                            out.chat_id,
                            "image",
                            content,
                            reply_to=reply_to,
                            in_thread=in_thread,
                            api_base=self.api_base,
                        )
                        if not used_reply:
                            reply_to = ""
                        continue
                    except ApiError as error:
                        if not (400 <= error.status < 500 or error.code != 0):
                            raise
                file_key, ftype = upload_file(self.app_key, self.app_secret, f.filename, data, api_base=self.api_base)
                msg_type = "media" if ftype == "mp4" else ("audio" if ftype == "opus" else "file")
                content = json_codec.dump_text({"file_key": file_key})
                _, used_reply, _ = _send_with_reply_fallback(
                    self.app_key,
                    self.app_secret,
                    out.chat_id,
                    msg_type,
                    content,
                    reply_to=reply_to,
                    in_thread=in_thread,
                    api_base=self.api_base,
                )
                if not used_reply:
                    reply_to = ""
            except Exception as error:  # noqa: BLE001
                failed = True
                log.warning("feishu: reply file %s not delivered: %s", f.blob_id, error)
        if failed:
            try:
                notice = dataclasses.replace(out, text=ATTACHMENT_NOTICE_TEXT, reply_to="", sender_name="", result="")
                self.send(notice)
            except Exception as error:  # noqa: BLE001
                log.warning("feishu: attachment failure notice failed: %s", error)

    # ---- 处理中状态回执（Multica typing_indicator.go + 话题运行状态卡片） ----

    def on_ingested(self, out: ce.OutboundMessage) -> None:
        if not out.reply_to:
            return
        try:
            rid = add_reaction(self.app_key, self.app_secret, out.reply_to, TYPING_EMOJI, api_base=self.api_base)
            if rid:
                with self._reaction_lock:
                    if len(self._reactions) > 2048:
                        self._reactions.pop(next(iter(self._reactions)))
                    self._reactions[out.reply_to] = rid
        except Exception as error:  # noqa: BLE001
            log.debug("feishu: add Typing reaction failed for %s: %s", out.reply_to, error)
        if out.chat_type == ce.GROUP:
            try:
                card_mid, _, opened_tid = _send_with_reply_fallback(
                    self.app_key,
                    self.app_secret,
                    out.chat_id,
                    "interactive",
                    status_card_json(out.engine_label, "running"),
                    reply_to=out.reply_to,
                    in_thread=True,
                    api_base=self.api_base,
                )
                if opened_tid:
                    out.opened_thread_id = opened_tid
                if card_mid:
                    with _STATUS_CARDS_LOCK:
                        if len(_STATUS_CARDS) > 2048:
                            _STATUS_CARDS.pop(next(iter(_STATUS_CARDS)))
                        _STATUS_CARDS[(self.info.id, out.reply_to)] = (card_mid, out.engine_label)
            except Exception as error:  # noqa: BLE001
                log.warning("feishu: send running status card failed for %s: %s", out.reply_to, error)

    def on_settled(self, out: ce.OutboundMessage, _done: bool) -> None:
        if not out.reply_to:
            return
        with self._reaction_lock:
            rid = self._reactions.pop(out.reply_to, "")
        with _STATUS_CARDS_LOCK:
            card_info = _STATUS_CARDS.pop((self.info.id, out.reply_to), None)
        try:
            if rid:
                delete_reaction(self.app_key, self.app_secret, out.reply_to, rid, api_base=self.api_base)
            else:
                for r in list_reactions(self.app_key, self.app_secret, out.reply_to, TYPING_EMOJI, api_base=self.api_base):
                    op = r.get("operator") if isinstance(r.get("operator"), dict) else {}
                    rtype = r.get("reaction_type") if isinstance(r.get("reaction_type"), dict) else {}
                    if (
                        str(rtype.get("emoji_type") or "").lower() == TYPING_EMOJI.lower()
                        and op.get("operator_type") == "app"
                        and op.get("operator_id") == self.app_key
                        and r.get("reaction_id")
                    ):
                        delete_reaction(self.app_key, self.app_secret, out.reply_to, str(r["reaction_id"]), api_base=self.api_base)
        except Exception as error:  # noqa: BLE001
            log.debug("feishu: clear Typing reaction failed for %s: %s", out.reply_to, error)
        if card_info is not None:
            card_mid, saved_label = card_info
            try:
                patch_message_card(
                    self.app_key,
                    self.app_secret,
                    card_mid,
                    status_card_json(saved_label or out.engine_label, "completed" if _done else "failed"),
                    api_base=self.api_base,
                )
            except Exception as error:  # noqa: BLE001
                log.warning("feishu: update status card %s failed: %s", card_mid, error)

    # ---- 收 ----

    def connect(self, stop: threading.Event, ready: Callable[[], None]) -> None:
        if self.handler is None:
            raise RuntimeError("feishu: inbound handler not configured")
        if not self.app_key or not self.app_secret:
            raise RuntimeError("feishu: app credentials not configured")
        try:
            self._connect(stop, ready)
        finally:
            if stop.is_set():
                _release_slot(self)

    def _refresh_bot_identity(self) -> None:
        try:
            bot = get_bot_info(self.app_key, self.app_secret, self.api_base)
            self.bot_open_id = bot.open_id
            self.bot_union_id = bot.union_id
            if bot.app_name:
                self.bot_name = bot.app_name
        except Exception as error:  # noqa: BLE001
            log.warning("feishu: bot identity refresh failed (%s): %s", self.info.id, error)

    def _connect(self, stop: threading.Event, ready: Callable[[], None]) -> None:
        self._refresh_bot_identity()
        endpoint = open_ws_endpoint(self.app_key, self.app_secret, self.api_base)
        try:
            ws = ws_connect(
                endpoint.url,
                open_timeout=15,
                ping_interval=None,  # 飞书长连接使用应用层二进制 ping 帧，禁用标准 WS ping 以免噪音
                close_timeout=10,
                max_size=8 << 20,
            )
        except Exception as error:  # noqa: BLE001
            raise RuntimeError(f"feishu ws: dial failed ({type(error).__name__})") from error

        write_lock = threading.Lock()
        ping_interval = [endpoint.ping_interval_sec]
        ping_wakeup = threading.Event()
        conn_closed = threading.Event()

        def write_frame(frame: Frame) -> None:
            raw = marshal_frame(frame)
            with write_lock:
                ws.send(raw)

        def ping_loop() -> None:
            send_now = True
            while not stop.is_set() and not conn_closed.is_set():
                if send_now:
                    try:
                        write_frame(new_ping_frame(endpoint.service_id))
                    except Exception as error:  # noqa: BLE001
                        log.debug("feishu ws: ping write failed (%s): %s", self.info.id, error)
                        try:
                            ws.close()
                        except Exception:  # noqa: BLE001
                            pass
                        return
                interval = max(ping_interval[0], 5.0)
                if ping_wakeup.wait(interval):
                    ping_wakeup.clear()
                    send_now = False
                    continue
                send_now = True

        with ws:
            ready()
            log.info(
                "feishu ws: connected inst=%s app=%s service_id=%s ping=%ss bot_open_id=%s",
                self.info.id,
                self.app_key,
                endpoint.service_id,
                int(endpoint.ping_interval_sec),
                self.bot_open_id,
            )
            ping_thread = threading.Thread(target=ping_loop, name=f"feishu-ping-{self.info.id}", daemon=True)
            ping_thread.start()
            last_rx = time.monotonic()
            try:
                while not stop.is_set():
                    try:
                        raw = ws.recv(timeout=1.0)
                    except TimeoutError:
                        read_limit = max(3.0 * ping_interval[0], 90.0)
                        if time.monotonic() - last_rx > read_limit:
                            raise RuntimeError("feishu ws: read heartbeat timeout")
                        continue
                    except ConnectionClosed as error:
                        raise RuntimeError(f"feishu ws: read closed: {error}") from error
                    last_rx = time.monotonic()
                    if isinstance(raw, str):
                        continue
                    self._handle_wire_frame(raw, endpoint.service_id, write_frame, ping_interval, ping_wakeup)
            finally:
                conn_closed.set()
                ping_wakeup.set()
                ping_thread.join(timeout=2.0)

    def _handle_wire_frame(
        self,
        raw: bytes,
        service_id: int,
        write_frame: Callable[[Frame], None],
        ping_interval: list[float],
        ping_wakeup: threading.Event,
    ) -> None:
        try:
            frame = unmarshal_frame(raw)
        except Exception as error:  # noqa: BLE001
            log.warning("feishu ws: malformed protobuf frame: %s", error)
            return

        if frame.method == METHOD_CONTROL:
            kind = frame.header_value(HEADER_TYPE)
            if kind == TYPE_PING:
                write_frame(new_pong_frame(service_id))
            elif kind == TYPE_PONG and frame.payload:
                try:
                    cfg = json_codec.loads(frame.payload)
                    nxt = float(cfg.get("PingInterval") or 0) if isinstance(cfg, dict) else 0
                    if nxt > 0 and nxt != ping_interval[0]:
                        ping_interval[0] = nxt
                        ping_wakeup.set()
                except ValueError:
                    pass
            return

        total, seq, chunk_id = _parse_chunk_headers(frame)
        payload = frame.payload or b""
        if total > 1:
            assembled, complete = self._assembler.admit(chunk_id, total, seq, payload)
            if not complete:
                return
            payload = assembled or b""

        event_type = peek_event_type(payload)
        log.info(
            "feishu ws: data frame inst=%s type=%s event_type=%s",
            self.info.id,
            frame.header_value(HEADER_TYPE),
            event_type,
        )

        try:
            decoded = decode_event(payload, self.info.id, self.bot_open_id, self.bot_union_id)
        except Exception as error:  # noqa: BLE001
            log.warning("feishu ws: event decode failed: %s", error)
            write_frame(new_ack_frame(frame, ok=True))
            return

        if decoded is None:
            log.info("feishu ws: ignored event inst=%s event_type=%s", self.info.id, event_type)
            write_frame(new_ack_frame(frame, ok=True))
            return

        log.info(
            "feishu ws: inbound inst=%s mid=%s chat_type=%s thread_id=%s root_id=%s parent_id=%s addressed=%s",
            self.info.id,
            decoded.msg.message_id,
            decoded.msg.chat_type,
            decoded.msg.thread_id or "-",
            decoded.root_id or "-",
            decoded.parent_id or "-",
            decoded.msg.addressed_to_bot,
        )
        assert self.slot is not None
        enqueued = self.slot.dispatcher.enqueue(decoded.msg.chat_id, {"decoded": decoded})
        write_frame(new_ack_frame(frame, ok=enqueued))

    def run_inbound(self, job: dict[str, Any]) -> None:
        decoded: DecodedEvent = job["decoded"]
        in_active_thread = False
        if decoded.msg.chat_type == ce.GROUP and decoded.msg.thread_id:
            owner = getattr(self.handler, "__self__", None)
            check = getattr(owner, "is_active_thread", None)
            if callable(check):
                in_active_thread = bool(
                    check(self.info.id, decoded.msg.chat_id, decoded.msg.thread_id, decoded.root_id)
                )
        enrich_inbound(
            decoded,
            self.app_key,
            self.app_secret,
            api_base=self.api_base,
            in_active_thread=in_active_thread,
        )
        msg = decoded.msg
        if self.bot_name:
            msg.extra.setdefault("bot_name", self.bot_name)
        if decoded.media:
            specs = decoded.media
            msg.pending_media = len(specs)
            msg.media_loader = lambda: load_media_specs(self.app_key, self.app_secret, specs, api_base=self.api_base)
        assert self.handler is not None
        try:
            self.handler(msg)
        except Exception as error:  # noqa: BLE001
            log.warning("feishu: inbound handler error (%s): %s", self.info.id, error)
            if msg.addressed_to_bot and ce.parse_issue_command(msg.command_text or msg.text) is not None:
                try:
                    self.send(
                        ce.OutboundMessage(
                            chat_id=msg.chat_id,
                            text=ce.ISSUE_DISPATCH_FAILED_TEXT,
                            chat_type=msg.chat_type,
                            thread_id=msg.thread_id,
                            reply_to=msg.message_id,
                            sender_id=msg.sender_id,
                            sender_name=msg.sender_name,
                            quote=msg.text,
                        )
                    )
                except Exception as send_err:  # noqa: BLE001
                    log.warning("feishu: issue dispatch-error reply failed: %s", send_err)


# ---------------------------------------------------------------------------
# 群记录与注册
# ---------------------------------------------------------------------------


class Presence:
    @staticmethod
    def on_route(session: Session, inst: tm.TeamChannelInstallation, msg: ce.InboundMessage) -> None:
        bot_name = str(msg.extra.get("bot_name") or "").strip()
        if bot_name and inst.bot_name != bot_name:
            inst.bot_name = bot_name[:256]
        if msg.chat_type != ce.GROUP:
            return
        now = iso()
        title = str(msg.extra.get("conversation_title") or "")[:256]
        row = session.get(tm.TeamChannelGroupPresence, (inst.id, msg.chat_id))
        if row is None:
            session.add(
                tm.TeamChannelGroupPresence(
                    installation_id=inst.id,
                    conversation_id=msg.chat_id[:128],
                    space_id=inst.space_id,
                    title=title,
                    mention_count=0,
                    created_at=now,
                    updated_at=now,
                )
            )
        elif title and row.title != title:
            row.title, row.updated_at = title, now
        session.flush()

    @staticmethod
    def on_appended(session: Session, inst: tm.TeamChannelInstallation, msg: ce.InboundMessage) -> None:
        if msg.chat_type != ce.GROUP:
            return
        row = session.get(tm.TeamChannelGroupPresence, (inst.id, msg.chat_id))
        if row is not None:
            row.last_active_at = row.updated_at = iso()
            row.mention_count = (row.mention_count or 0) + 1


def group_history(
    info: ce.InstallationInfo,
    chat_id: str,
    _asker_id: str,
    after: str,
    before: str,
    limit: int,
) -> dict[str, Any]:
    """实时读取飞书群聊记录（供 chat_history 工具按 page_token 分页向前回溯，遵循 /new、/clear 的 after 边界）。"""
    app_id = str(info.config.get("app_key") or info.config.get("app_id") or "")
    app_secret = str(info.secrets.get("app_secret") or "")
    api_base = _api_base(info.config)
    page_size = max(1, min(limit if limit > 0 else HISTORY_DEFAULT_LIMIT, HISTORY_MAX_LIMIT))

    items, next_token, has_more = list_messages(
        app_id,
        app_secret,
        chat_id,
        container_id_type="chat",
        sort_type="ByCreateTimeDesc",
        page_size=page_size,
        page_token=before,
        api_base=api_base,
    )

    after_ts_ms = 0
    if after:
        try:
            anchor_items = get_message_items(app_id, app_secret, after, api_base=api_base)
            if anchor_items:
                after_ts_ms = _parse_ts_ms(_str(anchor_items[0].get("create_time")))
        except Exception as error:  # noqa: BLE001
            log.debug("feishu group_history: get after anchor %s failed: %s", after, error)

    kept_desc: list[dict[str, Any]] = []
    hit_after = False
    for item in items:
        mid = _str(item.get("message_id"))
        if not mid:
            continue
        item_ts_ms = _parse_ts_ms(_str(item.get("create_time")))
        if after and mid == after:
            kept_desc.append(item)
            hit_after = True
            break
        if after_ts_ms > 0 and item_ts_ms > 0 and item_ts_ms < after_ts_ms:
            hit_after = True
            break
        if item.get("deleted") or _str(item.get("msg_type")) == "system":
            continue
        kept_desc.append(item)

    open_ids: list[str] = []
    for item in kept_desc:
        s = item.get("sender") if isinstance(item.get("sender"), dict) else {}
        if _str(s.get("sender_type")) != "app" and _str(s.get("id")):
            open_ids.append(_str(s["id"]))
    names: dict[str, str] = {}
    if open_ids:
        try:
            names = batch_get_user_names(app_id, app_secret, open_ids, api_base=api_base)
        except Exception as error:  # noqa: BLE001
            log.debug("feishu group_history: batch_get_user_names failed: %s", error)

    messages: list[dict[str, Any]] = []
    for item in reversed(kept_desc):
        mid = _str(item.get("message_id"))
        m_type = _str(item.get("msg_type"))
        m_raw = _str((item.get("body") or {}).get("content")) if isinstance(item.get("body"), dict) else ""
        body, _ = flatten_message(m_type, m_raw, message_id=mid, origin="recent")
        if m_type in ("text", "post"):
            body = resolve_mentions(
                body,
                [m for m in (item.get("mentions") or []) if isinstance(m, dict)],
                "",
                "",
            )
        s = item.get("sender") if isinstance(item.get("sender"), dict) else {}
        is_app = _str(s.get("sender_type")) == "app"
        sid = _str(s.get("id"))
        author = "Bot" if is_app else (names.get(sid) or sid)
        messages.append(
            {
                "id": mid,
                "role": "assistant" if is_app else "user",
                "author": author,
                "author_id": sid,
                "text": body.strip(),
                "ts": _str(item.get("create_time")),
            }
        )

    return {
        "channel_type": TYPE,
        "next_cursor": "" if (hit_after or not has_more) else next_token,
        "messages": messages,
    }


ce.FACTORIES[TYPE] = FeishuChannel
ce.VALIDATORS[TYPE] = validate_credentials
ce.HOOKS[TYPE] = Presence()
ce.GROUP_HISTORY[TYPE] = group_history
