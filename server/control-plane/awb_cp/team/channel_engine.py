"""聊天工具渠道引擎（ADR-0043）：和具体平台无关的那一半，照 Multica ``integrations/channel`` + ``channel/engine``。

- 适配器（钉钉、泛微……）只管和平台收发：把平台消息翻成 :class:`InboundMessage` 交给 :meth:`Router.handle`，
  按 :class:`OutboundMessage` 发回平台。它们登记在 :data:`FACTORIES`。
- 引擎管其余的：找连接 → 两段式去重 → 群里只认 @ → 账号绑定与成员校验 → 调用权限 → ``/issue`` →
  找到 / 新建 Team 对话（``/new``、``/clear``）→ 写消息、入队运行 → 跑完把结果发回原会话。
- :class:`Supervisor` 给每个启用中的连接起一条连接线程，断了按指数退避重连，配置改了就重连。

和 Multica 的差别：控制面是单进程，不要 Multica 跨副本的连接租约和 Redis 中继；附件照 Multica 在身份、成员、调用权限
都过了之后才取（``InboundMessage.media_loader``），但取回来直接存成对话附件，不走它的对象意图台账与对账；
机器人凭证照 GitLab 令牌的口径直接存库、接口不回原文，开关在管理端，不用 Multica 的 ``MULTICA_<平台>_SECRET_KEY``。
平台特有的环节（钉钉的表情回执、群记录）挂在 :data:`HOOKS` 和适配器的可选方法上，对应 Multica ResolverSet 里的
Typing / Session 钩子。
"""

from __future__ import annotations

import dataclasses
import json
import logging
import os
import random
import re
import threading
from dataclasses import dataclass, field
from typing import Any, Callable, Literal, Protocol

from sqlalchemy import delete, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from awb_cp import models as cm
from awb_cp.team import models as tm
from awb_cp.team.blobs import read_blob, save_blob
from awb_cp.team.chat import _publish_chat
from awb_cp.team.issues import create_issue, identifier
from awb_cp.team.runs import TERMINAL, will_retry
from awb_cp.team.core import (
    after_commit,
    ACTOR_MEMBER,
    LONG_TEXT_MAX,
    TeamContext,
    TeamError,
    TeamForbidden,
    can_invoke_employee,
    display_name,
    iso,
    iso_after,
    member_role,
    new_id,
    new_token,
    parse_iso,
    sha256_hex,
    wake_job,
)

log = logging.getLogger("awb.team.channel")

P2P, GROUP = "p2p", "group"

#: 绑定链接的有效期（照 Multica 约 15 分钟）
BINDING_TOKEN_TTL_SEC = 15 * 60
#: 占位后这么久还没处理完（进程死了），重投的消息可以接手
CLAIM_STALE_SEC = 5 * 60
#: 连接断开后重连的退避上限
RECONNECT_MAX_SEC = 60.0
#: 回复里引用提问原文最多带多少字
QUOTE_CHARS = 256
#: /issue 建的任务跑完一次发回会话的结果最多多少字，其余看任务（multica fork issueResultRunes）
ISSUE_RESULT_CHARS = 3000
#: 飞书群聊话题多久无活动自动归档（秒，默认 7 天）
THREAD_IDLE_ARCHIVE_SEC = 7 * 24 * 60 * 60


def _thread_idle_archive_sec() -> float:
    raw = os.environ.get("AWB_CHANNEL_THREAD_IDLE_SEC", "").strip()
    if not raw:
        return float(THREAD_IDLE_ARCHIVE_SEC)
    try:
        return float(raw)
    except ValueError:
        return float(THREAD_IDLE_ARCHIVE_SEC)


# ---------------------------------------------------------------------------
# 开关：钉钉、泛微由管理端「聊天工具渠道」打开（service.channel_enabled_types）；lab 的测试渠道看 AWB_CHANNEL_TEST
# ---------------------------------------------------------------------------


def test_channel_enabled() -> bool:
    return os.environ.get("AWB_CHANNEL_TEST", "") == "1"


def active_types(ctx: TeamContext) -> set[str]:
    """现在收发、能连接、界面上看得到的平台。"""
    return ctx.service.channel_enabled_types() | ({"test"} if test_channel_enabled() else set())


# ---------------------------------------------------------------------------
# 平台：连接要填什么、适配器工厂
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FieldSpec:
    key: str
    secret: bool
    min_len: int = 1


def _clip(value: str) -> str:
    return value[:128]


def _hashed(value: str) -> str:
    return sha256_hex(value)


def _token_fingerprint(value: str) -> str:
    """multica fork weaver tokenFingerprint。"""
    return "token:" + sha256_hex(value)[:24]


@dataclass(frozen=True)
class ChannelSpec:
    fields: tuple[FieldSpec, ...]
    #: 用哪个字段认机器人（写进 installation.app_id，同类型启用中的不能重复）
    route_field: str
    #: 认机器人的值怎么写进 app_id（它本身是密钥时只存哈希 / 指纹）
    route: Callable[[str], str] = _clip
    #: 另外哪些字段在同类型启用中的连接里也不能重复
    unique: tuple[str, ...] = ()


SPECS: dict[str, ChannelSpec] = {
    "dingtalk": ChannelSpec(fields=(FieldSpec("app_key", False), FieldSpec("app_secret", True)), route_field="app_key"),
    # 泛微 E10 照 multica fork：机器人按 Token 指纹去重；回调只带请求头 secret，按它逐个比对认出是哪个机器人，所以它也要唯一
    "weaver": ChannelSpec(fields=(FieldSpec("robot_token", True), FieldSpec("callback_secret", True, 8)),
                          route_field="robot_token", route=_token_fingerprint, unique=("callback_secret",)),
    "feishu": ChannelSpec(fields=(FieldSpec("app_key", False), FieldSpec("app_secret", True)), route_field="app_key"),
    "test": ChannelSpec(fields=(FieldSpec("secret", True, 8),), route_field="secret", route=_hashed),
}


MediaOrigin = Literal["message", "quote", "recent"]


@dataclass
class Media:
    """适配器已经从平台取回的附件内容。"""

    filename: str
    content_type: str
    data: bytes
    #: 媒体的占位符及它在 context、text 中的出现序号（从 0 开始）。空表示正文没有占位符。
    placeholder: str = ""
    inline_index: int = 0
    origin: MediaOrigin = "message"


@dataclass
class InboundMessage:
    """所有平台翻成的统一入站消息（Multica channel.InboundMessage）。"""

    installation_id: str
    #: 平台消息 id，去重键；空 = 平台没给，不去重
    message_id: str
    chat_id: str
    chat_type: str
    #: 平台用户 id，只在同一个机器人里稳定
    sender_id: str
    text: str
    #: 适配器加工 text（拼引用、群上下文）之前用户原本打的字；指令只认它。空 = 同 text
    command_text: str = ""
    sender_name: str = ""
    thread_id: str = ""
    #: 群消息是不是在叫机器人（@ 或回复机器人）；单聊忽略
    addressed_to_bot: bool = False
    #: 平台自带的「新会话」入口（引擎也会认 /clear）
    force_fresh: bool = False
    #: 已经取回的附件（lab 测试渠道直接给）
    media: list[Media] = field(default_factory=list)
    #: 还没取的附件个数和取它们的函数：引擎在身份、成员、调用权限都过了、真要用时才调（Multica MediaResolver）
    pending_media: int = 0
    media_loader: Callable[[], list[Media]] | None = None
    #: 适配器补在用户原话前面的上下文（引用的消息、群里最近的聊天）；只进对话内容，不参与指令解析
    context: str = ""
    #: context 里有用户自己选中的内容（引用的消息），光发 /clear、/new 也算带了输入（Multica HasSelectedContext）
    has_selected_context: bool = False
    #: 这一轮用户自己写、看得到的字（含附件标记、不含引用的历史，指令剥掉之前）：群里立刻回复时引用它。空 = text
    current_text: str = ""
    #: 适配器私有的数据（Multica InboundMessage.Raw），引擎原样带给 HOOKS
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def has_media(self) -> bool:
        return bool(self.media) or self.pending_media > 0

    def load_media(self) -> list[Media]:
        if self.media_loader is not None:
            loader, self.media_loader, self.pending_media = self.media_loader, None, 0
            try:
                self.media.extend(loader())
            except Exception as error:  # noqa: BLE001 - 附件取不到，消息照样处理（Multica 同）
                log.warning("channel media for %s not loaded: %s", self.message_id, error)
        return self.media


@dataclass(frozen=True)
class FileRef:
    """回复带的一个文件（数字员工 attachment_upload 的产物），内容用 :attr:`Router.read_file` 现取。"""

    blob_id: str
    filename: str
    content_type: str
    size_bytes: int


@dataclass
class OutboundMessage:
    """发回平台的一条消息（Multica channel.OutboundMessage）。

    单聊发给 ``sender_id``；群里发进 ``chat_id``，``reply_to`` / ``sender_*`` / ``quote`` 给平台引用原消息、@ 提问的人。
    ``direct_user_id`` 非空时不管在哪，都私聊发给这个人（绑定链接）。
    """

    chat_id: str
    text: str
    chat_type: str = P2P
    thread_id: str = ""
    reply_to: str = ""
    direct_user_id: str = ""
    #: 这条回复答的是谁（平台用户 id / 显示名）
    sender_id: str = ""
    sender_name: str = ""
    #: 提问原文的开头，平台没法按消息 id 引用时拿它做引用块
    quote: str = ""
    #: 这是一次运行的结果：chat = 对话的回复，issue = 渠道里 /issue 建的任务跑完一次。平台暂时够不到时适配器可以先压着
    result: str = ""
    #: 运行状态卡片与话题绑定元数据
    engine_label: str = ""
    run_id: str = ""
    route_id: str = ""
    opened_thread_id: str = ""


class Channel(Protocol):
    """适配器还可以有这些可选的：

    - ``on_ingested(out)`` 消息进了对话、``on_settled(out, done)`` 这一轮运行结束（``done`` = 回复已经成功发回去），
      ``out`` 指向用户那条消息（Multica TypingNotifier）。
    - ``send_files(out, files, read)``：回复的文字发出去之后，把回复带的文件发进同一个会话；``read(blob_id)`` 取内容。
      有它的平台，数字员工的提示词里才说能发文件（Multica ChatChannelDeliversFiles）。
    - ``issue_results = True``：渠道里 ``/issue`` 建的任务每跑完一次，结果发回原会话（multica fork 泛微）。
    """

    def connect(self, stop: threading.Event, ready: Callable[[], None]) -> None:
        """连上平台后调 ``ready()``，然后阻塞跑收消息循环，``stop`` 置位时返回；断了抛错，由 Supervisor 退避重连。"""

    def send(self, out: OutboundMessage) -> str:
        """发一条消息，返回平台消息 id。"""


class Hooks(Protocol):
    """平台在引擎流水线里的落库钩子（Multica 钉钉 groupPresenceObserver），都在引擎的事务里跑，抛错只记日志。"""

    def on_route(self, session: Session, inst: tm.TeamChannelInstallation, msg: InboundMessage) -> None:
        """调用权限过了、要进对话前（不含 /issue）。"""

    def on_appended(self, session: Session, inst: tm.TeamChannelInstallation, msg: InboundMessage) -> None:
        """用户消息写进对话之后。"""


HOOKS: dict[str, Hooks] = {}
#: 能实时读整个群聊记录的平台（multica fork 泛微 history.go）：
#: (连接, 群会话 id, 投递记录里最近的提问人, 这段上下文开始的那条平台消息 id, before, limit) -> 一页
#: ``{"messages": [...], "next_cursor": ...}``；没登记的平台由 chat_history 工具读存下的对话
GROUP_HISTORY: dict[str, Callable[[InstallationInfo, str, str, str, str, int], dict[str, Any]]] = {}
#: 连接时校验凭证（Multica 钉钉 RegisterBYO 当场换一次令牌）：填错抛 ValueError，信息给用户看
VALIDATORS: dict[str, Callable[[dict[str, str]], None]] = {}


@dataclass
class InstallationInfo:
    id: str
    channel_type: str
    config: dict[str, Any]
    secrets: dict[str, str]
    updated_at: str


#: (连接信息, 入站入口；只发不收时为 None) -> Channel
Factory = Callable[[InstallationInfo, "Callable[[InboundMessage], Result] | None"], Channel]
FACTORIES: dict[str, Factory] = {}


def id_marker(placeholder: str, attachment_id: str) -> str:
    """「[图片]」→「[图片: <id>]」：冒号前是平台怎么叫它，后面换成附件 id（Multica inlineAttachmentIDMarker）。"""
    label = placeholder.strip().removeprefix("[").removesuffix("]").split(":", 1)[0].strip()
    return f"[{label}: {attachment_id}]" if label else f"[{attachment_id}]"


def _media_marker(media: Media, attachment_id: str) -> str:
    image = media.content_type.startswith("image/")
    if image and media.origin == "quote":
        return "[引用图片]"
    if media.origin != "message":
        return id_marker(media.placeholder, attachment_id)
    if image:
        return ""
    label = media.filename.replace("\\", "\\\\").replace("[", "\\[").replace("]", "\\]") or "attachment"
    return f"[{label}](attachment://{attachment_id})"


def _compose_input(context: str, text: str, named: list[tuple[Media, str]], speaker: str) -> str:
    """按原始位置替换已下载附件的占位符，保留未下载附件的提示。"""
    context = context.strip()
    prefix = context + "\n\n" if context else ""
    body = prefix + text
    spots: list[tuple[int, int, str]] = []
    if speaker:
        # 发言人名称可能含占位符字样，排除在占位符计数之外。
        spots.append((len(prefix), len(prefix), f"{speaker}："))
    for media, attachment_id in named:
        if not media.placeholder:
            continue
        at = -1
        for _ in range(media.inline_index + 1):
            at = body.find(media.placeholder, at + 1)
            if at < 0:
                break
        if at >= 0:
            marker = _media_marker(media, attachment_id)
            end = at + len(media.placeholder)
            # 当前消息的图片占位符独占一行，删掉占位符时也收掉它后面的换行。
            if not marker and body[end:end + 1] == "\n":
                end += 1
            spots.append((at, end, marker))
    for start, end, marker in sorted(spots, reverse=True):
        body = body[:start] + marker + body[end:]
    return body.strip()


def delivers_files(channel_type: str) -> bool:
    return callable(getattr(FACTORIES.get(channel_type), "send_files", None))


def delivers_issue_results(channel_type: str) -> bool:
    return bool(getattr(FACTORIES.get(channel_type), "issue_results", False))


def auto_group_threads(channel_type: str) -> bool:
    cls = FACTORIES.get(channel_type)
    return bool(cls and getattr(cls, "auto_group_threads", False))


def _engine_label(engine: str, fallback: str = "") -> str:
    key = (engine or "").strip().lower()
    if key == "claude":
        return "Claude Code"
    if key == "codex":
        return "Codex"
    return (fallback or "Beatrice").strip()


# ---------------------------------------------------------------------------
# 指令（照 Multica fresh_command.go / issue_command.go）
# ---------------------------------------------------------------------------


def _leading_command(body: str, prefix: str) -> tuple[str, str] | None:
    """首个非空行以 ``prefix`` 开头（后面是空白或行尾）时返回 (首行剩余, 其余行)。"""
    lines = body.split("\n")
    first = next((i for i, line in enumerate(lines) if line.strip()), -1)
    if first < 0:
        return None
    trimmed = lines[first].lstrip(" \t")
    if not trimmed.startswith(prefix):
        return None
    rest = trimmed[len(prefix):]
    if rest and rest[0] not in " \t":
        return None
    return rest, "\n".join(lines[first + 1:]) if first + 1 < len(lines) else ""


def parse_control_command(body: str) -> tuple[str, str] | None:
    """``/new [消息]`` → ("new", 消息)；``/clear [消息]`` → ("clear", 消息)。"""
    for kind in ("new", "clear"):
        hit = _leading_command(body, "/" + kind)
        if hit is not None:
            first, others = hit
            parts = [p for p in (first.strip(),) if p] + ([others] if others else [])
            return kind, "\n".join(parts).rstrip(" \t\n")
    return None


def parse_issue_command(body: str) -> tuple[str, str] | None:
    """``/issue <标题>\\n<描述>`` → (标题, 描述)；标题可能为空（回用法提示）。"""
    hit = _leading_command(body, "/issue")
    if hit is None:
        return None
    first, others = hit
    return first.strip(), others.rstrip(" \t\n")


def is_help_command(body: str) -> bool:
    return _leading_command(body, "/help") is not None


def is_archive_command(body: str) -> bool:
    for cmd in ("/archive", "/close", "/done"):
        hit = _leading_command(body, cmd)
        if hit is not None and not hit[0].strip() and not hit[1].strip():
            return True
    return False


_SENDER_ESCAPES = {"\\": "\\\\", "*": "\\*", "_": "\\_", "[": "\\[", "]": "\\]", "`": "\\`", "<": "&lt;", ">": "&gt;",
                   "&": "&amp;"}


def format_quoted(sender: str, body: str) -> str:
    """引用的一条消息渲染成 Markdown 引用块（Multica channel.FormatQuotedMessage）。"""
    body = body.replace("\r\n", "\n").strip()
    if not body:
        return ""
    quote = "\n".join("> " + line if line else ">" for line in body.split("\n"))
    sender = " ".join(sender.split())
    if sender:
        # 平台显示名是纯文本：转义后才不会变成 Markdown，也不会被当成 [Image] 这类附件标记
        sender = "".join(_SENDER_ESCAPES.get(ch, ch) for ch in sender)
        quote = f"> **{sender}:**\n>\n{quote}"
    return quote


def split_text(text: str, limit: int) -> list[str]:
    """长回复按 ``limit`` 字切成几条，尽量在换行处断（Multica weaver splitMessage）。"""
    out = []
    while len(text) > limit:
        cut = next((i for i in range(limit, limit // 2, -1) if text[i - 1] == "\n"), limit)
        out.append(text[:cut].rstrip("\n"))
        text = text[cut:]
    return out + [text]


# ---------------------------------------------------------------------------
# 结果与回复文案
# ---------------------------------------------------------------------------

DROPPED, NEEDS_BINDING, INGESTED, FRESH_PENDING, CHAT_STARTED = (
    "dropped", "needs_binding", "ingested", "fresh_pending", "chat_started")
ISSUE_USAGE, AGENT_OFFLINE, AGENT_ARCHIVED, INVOKE_DENIED = (
    "issue_usage", "agent_offline", "agent_archived", "invoke_denied")
TARGET_UNAVAILABLE, SSH_DISABLED, COMMAND_PENDING, INTERNAL_ERROR = (
    "target_unavailable", "ssh_disabled", "command_pending", "internal_error")
HELP = "help"
THREAD_PROMPT, THREAD_ARCHIVED = "thread_prompt", "thread_archived"


@dataclass
class Result:
    outcome: str
    drop_reason: str = ""
    chat_id: str = ""
    run_id: str = ""
    issue_identifier: str = ""
    issue_title: str = ""
    issue_duplicate: bool = False
    #: 回执里写的任务编号：打开这个任务的链接（Markdown）
    issue_link: str = ""
    #: /issue 没带标题、但带了图（Multica IssueUsageHadMedia）
    issue_usage_had_media: bool = False
    binding_url: str = ""
    detail: str = ""
    _route_run_id: str = ""
    _route_id: str = ""
    _context_since: str = ""

    def view(self) -> dict[str, Any]:
        return {k: v for k, v in self.__dict__.items() if not k.startswith("_") and v not in ("", False)}


def _log_inbound_route(msg: InboundMessage, channel_type: str, result: Result) -> Result:
    log.info("channel.inbound_route %s", json.dumps({
        "channel": channel_type,
        "installation_id": msg.installation_id,
        "message_id": msg.message_id,
        "chat_id": result.chat_id or None,
        "run_id": result.run_id or result._route_run_id or None,
        "route_id": result._route_id or None,
        "context_since": result._context_since or None,
        "issue_identifier": result.issue_identifier or None,
        "outcome": result.outcome,
        "reason": result.drop_reason or None,
    }, ensure_ascii=False, separators=(",", ":")))
    return result


#: 引擎里抛出的原因码 → 结论。没列出来的码一律是内部错误，不冒充「不在线」。
REFUSAL_OUTCOMES = {
    "agent_unavailable": AGENT_OFFLINE,  # 员工没有节点 / 节点离线（/issue 路径，issues.py 抛的 TeamError）
    "team_chat_employee_archived": AGENT_ARCHIVED,
    "target_unavailable": TARGET_UNAVAILABLE,  # enqueue 的 blocked 原因：员工不存在或已归档
    "ssh_disabled": SSH_DISABLED,  # enqueue 的 blocked 原因：SSH 工具关着，接 SVN 项目
    "team_chat_command_pending": COMMAND_PENDING,  # 对话里还有没处理完的原生命令
}


def refused(error: TeamError) -> Result:
    """这条消息发不进去时的结论：权限、原因码对得上的各给一句，其余记成内部错误。"""
    if isinstance(error, TeamForbidden):
        return Result(INVOKE_DENIED, "invoke_denied", detail=error.code)
    outcome = REFUSAL_OUTCOMES.get(error.code)
    if outcome is None:
        log.warning("channel message failed inside the engine: %s", error.code)
        outcome = INTERNAL_ERROR
    return Result(outcome, drop_reason=error.code if outcome in (TARGET_UNAVAILABLE, SSH_DISABLED) else "",
                  detail=error.code)


#: 这几种是「现在处理不了」的状态通知：群里只发进会话，不引用、不 @ 这条（可能是在回之前积压的输入）
STATUS_NOTICES = (AGENT_OFFLINE, AGENT_ARCHIVED, TARGET_UNAVAILABLE, SSH_DISABLED, COMMAND_PENDING)

# 文案照 Multica（钉钉、泛微适配器的回复，中文取 multica fork 泛微那一份），智能体 → 数字员工、工作区 → 团队空间
AGENT_OFFLINE_TEXT = "⚠️ 数字员工不在线，这条消息暂时不会被处理。"
ARCHIVED_TEXT = "⚠️ 这名数字员工已归档，无法回复。请联系团队空间管理员。"
TARGET_UNAVAILABLE_TEXT = "⚠️ 这名数字员工现在接不了消息。请联系团队空间管理员。"
SSH_DISABLED_TEXT = "⚠️ 这名数字员工的「SSH 工具」已关闭，接不了这个 SVN 项目的消息。请联系它的所有者开启。"
COMMAND_PENDING_TEXT = "⚠️ 数字员工还在处理上一条操作，这条消息请稍后再发。"
CHAT_INTERNAL_ERROR_TEXT = "⚠️ 内部出错，这条消息没能处理，请再试一次。"
FRESH_PENDING_TEXT = "✅ 已清空上下文，下一条消息会重新开始。"
CHAT_STARTED_TEXT = "✅ 已开始新的 Beatrice 对话，下一条消息会进入这个对话。"
THREAD_PROMPT_TEXT = "💡 小提示：直接说需求就好"
THREAD_ARCHIVED_TEXT = "🗄️ 话题已归档"
NO_ACTIVE_THREAD_TEXT = "当前没有进行中的话题。"
HELP_TEXT = (
    "**Beatrice 机器人命令**\n\n"
    "- `/help` 查看命令。\n"
    "- `/new [消息]` 新开对话，可把消息作为第一条发送。\n"
    "- `/clear [消息]` 清空数字员工的当前对话上下文，保留聊天记录。\n"
    "- `/archive` 归档当前话题（群聊中归档后不再自动回复，重新 @ 机器人可继续）。\n"
    "- `/issue <标题>` 创建任务并交给这名数字员工。任务描述可另起一行。\n\n"
    "群聊中请先 @ 机器人。"
)
ISSUE_USAGE_TEXT = "请带上任务标题：\n\n`/issue <标题>`\n\n`[描述]`（可选，另起一行）"
ISSUE_USAGE_WITH_MEDIA_TEXT = "请加上标题，连同图片重新发送（*图片放在命令前面或后面都可以*）：\n\n`/issue <标题>`\n\n`[描述]`（可选）"
INVOKE_DENIED_TEXT = "⚠️ 你没有权限运行这名数字员工。如需使用，请联系它的所有者。"
ISSUE_NOT_MEMBER_TEXT = "你不是这个 Beatrice 团队空间的成员，不能替你建任务。请团队空间管理员邀请你后再发一次。"
ISSUE_DISPATCH_FAILED_TEXT = "⚠️ 内部出错，没能创建这个任务，请再试一次。"
NO_PUBLIC_URL_TEXT = "Beatrice 管理员还没填对外访问地址，暂时没法关联账号，请联系管理员。"
#: 绑定提示里怎么称呼成员的平台账号
PLATFORM_NAMES = {"dingtalk": "钉钉", "weaver": "泛微", "feishu": "飞书", "test": "聊天工具"}


def issue_label(space_id: str, issue_id: str, ident: str) -> str:
    """任务编号写成打开 Beatrice 里这个任务的链接（Multica issueLabel 链到网页；Beatrice 没有网页版，用桌面深链）。"""
    return f"[{ident}](beatrice://team/{space_id}/issues/{issue_id})"


def binding_prompt(channel_type: str, url: str) -> str:
    platform = PLATFORM_NAMES.get(channel_type, "聊天工具")
    return f"👋 和我对话前，先把你的{platform}账号关联到 Beatrice：[关联账号]({url})\n\n（链接 15 分钟内有效）"


def reply_text(res: Result, channel_type: str, command_text: str) -> str:
    """引擎对这条消息的处理结论要不要先回一句（运行结果另由 :meth:`Router.on_run_status_changed` 发）。"""
    if res.outcome == HELP:
        return HELP_TEXT
    if res.outcome == NEEDS_BINDING:
        return binding_prompt(channel_type, res.binding_url) if res.binding_url else NO_PUBLIC_URL_TEXT
    if res.outcome == INVOKE_DENIED:
        return INVOKE_DENIED_TEXT
    if res.outcome == AGENT_ARCHIVED:
        return ARCHIVED_TEXT
    if res.outcome == AGENT_OFFLINE:
        return AGENT_OFFLINE_TEXT
    if res.outcome == TARGET_UNAVAILABLE:
        return TARGET_UNAVAILABLE_TEXT
    if res.outcome == SSH_DISABLED:
        return SSH_DISABLED_TEXT
    if res.outcome == COMMAND_PENDING:
        return COMMAND_PENDING_TEXT
    if res.outcome == INTERNAL_ERROR:
        return ISSUE_DISPATCH_FAILED_TEXT if parse_issue_command(command_text) is not None else CHAT_INTERNAL_ERROR_TEXT
    if res.outcome == FRESH_PENDING:
        return FRESH_PENDING_TEXT
    if res.outcome == CHAT_STARTED:
        return CHAT_STARTED_TEXT
    if res.outcome == THREAD_PROMPT:
        return THREAD_PROMPT_TEXT
    if res.outcome == THREAD_ARCHIVED:
        return THREAD_ARCHIVED_TEXT if res.detail != "empty" else NO_ACTIVE_THREAD_TEXT
    if res.outcome == ISSUE_USAGE:
        return ISSUE_USAGE_WITH_MEDIA_TEXT if res.issue_usage_had_media else ISSUE_USAGE_TEXT
    if res.outcome == INGESTED and res.issue_identifier:
        label = res.issue_link or res.issue_identifier
        if res.issue_duplicate:
            return f"⚠️ 没有新建：已有进行中的任务 {label}：{res.issue_title}"
        return f"✅ 已创建任务 {label}：{res.issue_title}"
    # 被丢掉的只有 /issue 回一句拒绝（Multica droppedReplyText）：发了指令却没回音会以为在办；其余的不出声
    if res.outcome == DROPPED and res.drop_reason == "non_member" and parse_issue_command(command_text) is not None:
        return ISSUE_NOT_MEMBER_TEXT
    return ""


# ---------------------------------------------------------------------------
# 入站流水线（Multica engine/router.go）
# ---------------------------------------------------------------------------


class Router:
    def __init__(self, ctx: TeamContext, supervisor: "Supervisor") -> None:
        self.ctx = ctx
        self.supervisor = supervisor
        #: 后台活怎么起（测试里换成同步执行）
        self.spawn: Callable[[Callable[[], None]], None] = \
            lambda fn: threading.Thread(target=fn, name="team-channel", daemon=True).start()
        self._thread_anchors: dict[tuple[str, str], str] = {}
        self._thread_anchor_lock = threading.Lock()

    def _remember_thread_anchor(self, inst_id: str, thread_id: str, message_id: str) -> None:
        if not inst_id or not thread_id or not message_id:
            return
        with self._thread_anchor_lock:
            if len(self._thread_anchors) > 4096:
                self._thread_anchors.pop(next(iter(self._thread_anchors)))
            self._thread_anchors[(inst_id, thread_id)] = message_id

    def _thread_anchor(self, inst_id: str, thread_id: str) -> str:
        with self._thread_anchor_lock:
            return self._thread_anchors.get((inst_id, thread_id), "")

    def _find_thread_binding(
        self,
        session: Session,
        inst_id: str,
        chat_id: str,
        thread_id: str,
        root_id: str = "",
    ) -> tm.TeamChannelChatBinding | None:
        if thread_id:
            row = session.scalar(select(tm.TeamChannelChatBinding).where(
                tm.TeamChannelChatBinding.installation_id == inst_id,
                tm.TeamChannelChatBinding.external_chat_id == chat_id,
                tm.TeamChannelChatBinding.thread_id == thread_id,
            ))
            if row is not None:
                return row
        if root_id:
            row = session.scalar(select(tm.TeamChannelChatBinding).where(
                tm.TeamChannelChatBinding.installation_id == inst_id,
                tm.TeamChannelChatBinding.external_chat_id == chat_id,
                tm.TeamChannelChatBinding.thread_id == f"root:{root_id}",
            ))
            if row is not None:
                if thread_id:
                    existing = session.scalar(select(tm.TeamChannelChatBinding.id).where(
                        tm.TeamChannelChatBinding.installation_id == inst_id,
                        tm.TeamChannelChatBinding.external_chat_id == chat_id,
                        tm.TeamChannelChatBinding.thread_id == thread_id,
                    ))
                    if existing is None:
                        row.thread_id = thread_id
                        row.updated_at = iso()
                return row
        return None

    def _find_active_thread_binding(
        self,
        session: Session,
        inst_id: str,
        chat_id: str,
        thread_id: str,
        root_id: str = "",
    ) -> tuple[tm.TeamChannelChatBinding, tm.TeamChat] | None:
        route = self._find_thread_binding(session, inst_id, chat_id, thread_id, root_id)
        if route is None:
            return None
        chat = session.get(tm.TeamChat, route.chat_id)
        if chat is None or chat.status != "active":
            return None
        return route, chat

    def _resolve_thread_anchor(self, session: Session, inst_id: str, chat_id: str, thread_id: str) -> str:
        if not thread_id:
            return ""
        reply_to = self._thread_anchor(inst_id, thread_id)
        if reply_to:
            return reply_to
        return session.scalar(select(tm.TeamChannelRunDelivery.reply_to).where(
            tm.TeamChannelRunDelivery.installation_id == inst_id,
            tm.TeamChannelRunDelivery.external_chat_id == chat_id,
            tm.TeamChannelRunDelivery.thread_id == thread_id,
            tm.TeamChannelRunDelivery.reply_to != "",
        ).order_by(tm.TeamChannelRunDelivery.created_at.desc()).limit(1)) or ""

    def is_active_thread(self, installation_id: str, chat_id: str, thread_id: str, root_id: str = "") -> bool:
        if not thread_id:
            return False
        with self.ctx.session() as session:
            return self._find_active_thread_binding(session, installation_id, chat_id, thread_id, root_id) is not None

    def _bind_opened_thread(
        self,
        inst_id: str,
        route_id: str,
        run_id: str,
        thread_id: str,
        anchor_message_id: str,
    ) -> None:
        if not thread_id:
            return
        self._remember_thread_anchor(inst_id, thread_id, anchor_message_id)
        if not route_id:
            return
        with self.ctx.session() as session:
            route = session.get(tm.TeamChannelChatBinding, route_id)
            if route is not None and (not route.thread_id or route.thread_id.startswith("root:")):
                clash = session.scalar(select(tm.TeamChannelChatBinding.id).where(
                    tm.TeamChannelChatBinding.installation_id == inst_id,
                    tm.TeamChannelChatBinding.external_chat_id == route.external_chat_id,
                    tm.TeamChannelChatBinding.thread_id == thread_id,
                ))
                if clash is None:
                    route.thread_id = thread_id
                    route.updated_at = iso()
            if run_id:
                delivery = session.get(tm.TeamChannelRunDelivery, run_id)
                if delivery is not None and (not delivery.thread_id or delivery.thread_id.startswith("root:")):
                    delivery.thread_id = thread_id
            wake_job(session, "channel-thread-archive")

    # ---------------- 入口 ----------------

    def handle(self, msg: InboundMessage) -> Result:
        """适配器收到一条消息就调它。产品层面的结局（被丢、要绑定……）都是正常返回；抛错 = 基础设施坏了。"""
        if not msg.command_text:
            msg.command_text = msg.text
        typed = msg.command_text  # 指令剥掉之前用户打的字：拒绝 /issue、群里回复引用原话都看它
        visible = msg.current_text or msg.text
        control = parse_control_command(msg.command_text)
        start_chat = control is not None and control[0] == "new"
        bare_fresh = False
        if start_chat:
            if msg.text == msg.command_text:
                msg.text = control[1]
            msg.command_text = control[1]
        elif control is not None:
            already = msg.force_fresh
            msg.force_fresh = True
            bare_fresh = control[1] == ""
            if not already:
                msg.text = control[1]

        with self.ctx.session() as session:
            inst = session.get(tm.TeamChannelInstallation, msg.installation_id)
            if inst is None:
                return _log_inbound_route(msg, "unknown", Result(DROPPED, "invalid_event"))
            space_id, channel_type = inst.space_id, inst.channel_type
            # 管理端关掉了这个平台：消息不处理，连接留着，重新打开后照常
            reason = ("revoked_installation" if inst.status != "active"
                      else "" if inst.channel_type in active_types(self.ctx) else "platform_disabled")
            if reason:
                _audit(session, inst, msg, reason)
        if reason:
            return _log_inbound_route(msg, channel_type, Result(DROPPED, reason))

        token = self._claim(space_id, msg) if msg.message_id else ""
        if token is None:
            with self.ctx.session() as session:
                _audit(session, session.get(tm.TeamChannelInstallation, msg.installation_id), msg, "duplicate")
            return _log_inbound_route(msg, channel_type, Result(DROPPED, "duplicate"))
        try:
            with self.ctx.session() as session:
                res, after = self._process(session, msg, bare_fresh=bare_fresh, start_chat=start_chat)
                if token:
                    self._mark(session, msg, token)
        except TeamError as error:  # 流水线里没单独接住的（附件存不下……）也要回一句，两个适配器都从这里出去
            if token:
                self._release(msg, token)
            res, after = refused(error), None
        except Exception:
            if token:
                self._release(msg, token)
            raise
        # The route and run have been committed. A later reply failure does not erase this receipt.
        _log_inbound_route(msg, channel_type, res)
        if after is not None:
            after()
        text = reply_text(res, channel_type, typed)
        if text:
            self._reply(msg, res, text, visible)
        return res

    # ---------------- 去重（两段式，Multica Deduper） ----------------

    def _claim(self, space_id: str, msg: InboundMessage) -> str | None:
        token = new_token("tchc")
        try:
            with self.ctx.session() as session:
                session.add(tm.TeamChannelInboundDedup(installation_id=msg.installation_id, message_id=msg.message_id,
                                                       space_id=space_id, status="claimed", claim_token=token,
                                                       claimed_at=iso()))
            return token
        except IntegrityError:
            pass
        with self.ctx.session() as session:
            row = session.get(tm.TeamChannelInboundDedup, (msg.installation_id, msg.message_id))
            if row is None or row.status == "done":
                return None
            claimed = parse_iso(row.claimed_at)
            stale = parse_iso(iso_after(-CLAIM_STALE_SEC))
            if claimed is None or stale is None or claimed > stale:
                return None
            row.claim_token, row.claimed_at = token, iso()  # 上一次处理的进程没了：接手
        return token

    @staticmethod
    def _mark(session: Session, msg: InboundMessage, token: str) -> None:
        row = session.get(tm.TeamChannelInboundDedup, (msg.installation_id, msg.message_id))
        if row is not None and row.claim_token == token:
            row.status = "done"

    def _release(self, msg: InboundMessage, token: str) -> None:
        with self.ctx.session() as session:
            session.execute(delete(tm.TeamChannelInboundDedup).where(
                tm.TeamChannelInboundDedup.installation_id == msg.installation_id,
                tm.TeamChannelInboundDedup.message_id == msg.message_id,
                tm.TeamChannelInboundDedup.claim_token == token))

    # ---------------- 主流程 ----------------

    def _process(self, session: Session, msg: InboundMessage, *, bare_fresh: bool,
                 start_chat: bool) -> tuple[Result, Callable[[], None] | None]:
        inst = session.get(tm.TeamChannelInstallation, msg.installation_id)
        root_id = str(msg.extra.get("root_id") or "")
        thread_mode = msg.chat_type == GROUP and auto_group_threads(inst.channel_type)
        # 3. 群里没叫机器人的不处理，但活跃话题内免 @ 直接接续（在身份之前：没绑定的人在群里闲聊不会被发绑定链接刷屏）
        active_thread_pair = None
        if msg.chat_type == GROUP and not msg.addressed_to_bot:
            if thread_mode and msg.thread_id:
                active_thread_pair = self._find_active_thread_binding(session, inst.id, msg.chat_id, msg.thread_id, root_id)
            if active_thread_pair is None:
                _audit(session, inst, msg, "not_addressed")
                return Result(DROPPED, "not_addressed"), None
        # 4. 身份：平台账号 → Beatrice 账号，每条都重新确认还是团队空间成员
        binding = session.get(tm.TeamChannelUserBinding, (inst.id, msg.sender_id))
        if binding is None:
            _audit(session, inst, msg, "unbound_user")
            return Result(NEEDS_BINDING, "unbound_user", binding_url=self._binding_url(session, inst, msg)), None
        user = session.get(cm.User, binding.user_id)
        if user is None or not user.active or member_role(session, inst.space_id, binding.user_id) is None:
            _audit(session, inst, msg, "non_member")
            return Result(DROPPED, "non_member"), None
        user_id = binding.user_id
        employee = session.get(tm.TeamEmployee, inst.employee_id)
        if employee is None or employee.archived_at or employee.deleted_at:
            return Result(AGENT_ARCHIVED), None
        # 4b. 调用权限只看发消息的人，不看群会话的归属人（Multica MUL-3963）
        if not can_invoke_employee(session, employee, actor_type=ACTOR_MEMBER, actor_id=user_id):
            _audit(session, inst, msg, "invoke_denied")
            return Result(INVOKE_DENIED, "invoke_denied"), None

        # /new 或 /clear 后的正文是发给员工的消息，哪怕它以 /help 开头。
        if not start_chat and not msg.force_fresh and is_help_command(msg.command_text):
            return Result(HELP), None

        if not start_chat and not msg.force_fresh and is_archive_command(msg.command_text):
            arch_route = (
                self._find_thread_binding(session, inst.id, msg.chat_id, msg.thread_id, root_id)
                if msg.thread_id
                else session.scalar(select(tm.TeamChannelChatBinding).where(
                    tm.TeamChannelChatBinding.installation_id == inst.id,
                    tm.TeamChannelChatBinding.external_chat_id == msg.chat_id,
                    tm.TeamChannelChatBinding.thread_id == "",
                ))
            )
            arch_chat = session.get(tm.TeamChat, arch_route.chat_id) if arch_route is not None else None
            if arch_route is not None and arch_chat is not None and arch_chat.status == "active":
                now_ts = iso()
                arch_chat.status = "archived"
                arch_chat.updated_at = now_ts
                arch_route.updated_at = now_ts
                return Result(THREAD_ARCHIVED, chat_id=arch_chat.id, _route_id=arch_route.id), None
            return Result(THREAD_ARCHIVED, detail="empty"), None

        if thread_mode and msg.thread_id and msg.message_id:
            self._remember_thread_anchor(inst.id, msg.thread_id, msg.message_id)

        # 7. /issue：建任务指派给这名员工，不进对话（Multica：命令本身不出现在 Chat 里）
        command = None if start_chat else parse_issue_command(msg.command_text)
        if command is not None:
            return self._issue(session, inst, employee, user_id, msg, command), None
        hook = HOOKS.get(inst.channel_type)
        if hook is not None:
            _run_hook(session, hook.on_route, inst, msg)
        # 光发 /clear、/new 也算带了输入的：用户选中的上下文（引用的消息）、附件（Multica persistStartedMessage）
        has_input = msg.has_selected_context or msg.has_media

        # 群聊纯 @ 机器人（不带文字/附件/指令）：直接拉起话题并发一条引导语
        if thread_mode and not start_chat and not msg.force_fresh and not msg.text.strip() and not has_input:
            owner = inst.installer_id
            if msg.thread_id:
                route = self._find_thread_binding(session, inst.id, msg.chat_id, msg.thread_id, root_id)
                chat = session.get(tm.TeamChat, route.chat_id) if route is not None else None
                if chat is None or chat.status != "active" or chat.user_id != owner:
                    chat = self._new_chat(session, inst, owner)
                    if route is None:
                        route = tm.TeamChannelChatBinding(
                            id=new_id("tchb"), installation_id=inst.id, space_id=inst.space_id,
                            external_chat_id=msg.chat_id, thread_id=msg.thread_id, chat_type=GROUP,
                            chat_id=chat.id, pending_fresh=False, created_at=iso(), updated_at=iso())
                        session.add(route)
                    else:
                        route.chat_id, route.pending_fresh, route.updated_at = chat.id, False, iso()
                else:
                    route.updated_at = iso()
            else:
                chat = self._new_chat(session, inst, owner)
                route = tm.TeamChannelChatBinding(
                    id=new_id("tchb"), installation_id=inst.id, space_id=inst.space_id,
                    external_chat_id=msg.chat_id, thread_id=f"root:{msg.message_id}", chat_type=GROUP,
                    chat_id=chat.id, pending_fresh=False, created_at=iso(), updated_at=iso())
                session.add(route)
            session.flush()
            wake_job(session, "channel-thread-archive")
            return Result(THREAD_PROMPT, chat_id=chat.id, _route_id=route.id), None

        # 5-6. 找到这个平台会话现在接着的 Team 对话；群会话归连接机器人的人（Multica: creator=installer）
        owner = inst.installer_id if msg.chat_type == GROUP else user_id
        if thread_mode:
            if msg.thread_id:
                route = self._find_thread_binding(session, inst.id, msg.chat_id, msg.thread_id, root_id)
                binding_thread_id = msg.thread_id
            else:
                route = None
                binding_thread_id = f"root:{msg.message_id}"
        else:
            route = session.scalar(select(tm.TeamChannelChatBinding).where(
                tm.TeamChannelChatBinding.installation_id == inst.id,
                tm.TeamChannelChatBinding.external_chat_id == msg.chat_id,
                tm.TeamChannelChatBinding.thread_id == msg.thread_id))
            binding_thread_id = msg.thread_id
        chat = session.get(tm.TeamChat, route.chat_id) if route is not None else None
        if start_chat or msg.force_fresh:
            # 新的上下文从这条开始：之后数字员工翻聊天记录只看得到这之后的（Multica channel context revision）
            context_since, context_start = iso(), msg.message_id[:128]
        else:
            context_since = context_start = None
        # 平台账号改绑给了别人：私聊不接着用前一个人的对话（群聊的 owner 始终是安装者）
        if start_chat or chat is None or chat.status != "active" or chat.user_id != owner:
            chat = self._new_chat(session, inst, owner)
            if route is None:
                route = tm.TeamChannelChatBinding(
                    id=new_id("tchb"), installation_id=inst.id, space_id=inst.space_id, external_chat_id=msg.chat_id,
                    thread_id=binding_thread_id, chat_type=msg.chat_type, chat_id=chat.id, pending_fresh=False,
                    created_at=iso(), updated_at=iso())
                session.add(route)
            route.chat_id, route.pending_fresh, route.updated_at = chat.id, False, iso()
            route.context_since, route.context_start_message_id = None, ""
        else:
            route.updated_at = iso()
        if context_since is not None:
            route.context_since, route.context_start_message_id = context_since, context_start
        session.flush()
        route_log = {"_route_id": route.id, "_context_since": route.context_since or ""}
        if start_chat and not msg.text.strip() and not has_input:
            if thread_mode:
                wake_job(session, "channel-thread-archive")
            return Result(CHAT_STARTED, chat_id=chat.id, **route_log), None
        if bare_fresh and not has_input:
            route.pending_fresh, route.updated_at = True, iso()
            if thread_mode:
                wake_job(session, "channel-thread-archive")
            return Result(FRESH_PENDING, chat_id=chat.id, **route_log), None

        # 8. 写消息、入队运行（群里的消息标上是谁说的：同一段对话里有好几个人）
        speaker = display_name(session, user_id) if msg.chat_type == GROUP else ""
        media = msg.load_media()
        chats = self.ctx.services["chat"]
        try:
            # 发不出去（员工离线、有原生命令待处理、SSH 门禁……）时连同已写的消息和附件一起退回：
            # 不能留下一条没有运行的孤儿消息，之后被当成「最新的用户消息」读进下一轮
            with session.begin_nested():
                attachment_ids = [self._save_media(session, inst, user_id, m) for m in media]
                # IM 消息不受我们的长度限制，用户也没法在 IM 里改短重发：超出聊天正文上限的部分截掉
                content = _compose_input(msg.context, msg.text, list(zip(media, attachment_ids)), speaker)[:LONG_TEXT_MAX]
                sent = chats.send(session, chat, user_id, content, attachment_ids or None,
                                  force_fresh=msg.force_fresh or route.pending_fresh)
        except TeamError as error:
            return refused(error), None
        route.pending_fresh, route.updated_at = False, iso()
        if thread_mode:
            wake_job(session, "channel-thread-archive")
        if hook is not None:
            _run_hook(session, hook.on_appended, inst, msg)
        # 回复里引用的是写进对话的那条（含引用的历史，Multica sealedInputQuote）
        quote = "\n\n".join(p for p in (msg.context.strip(), msg.text) if p)
        session.add(tm.TeamChannelRunDelivery(
            run_id=sent["run_id"], installation_id=inst.id, space_id=inst.space_id, external_chat_id=msg.chat_id,
            thread_id=route.thread_id, reply_to=msg.message_id, chat_type=msg.chat_type, sender_id=msg.sender_id,
            sender_name=msg.sender_name[:128], quote=quote[:QUOTE_CHARS], status="pending",
            created_at=iso()))
        seed = sent.get("title_seed")
        chat_id = chat.id
        anchor = OutboundMessage(
            chat_id=msg.chat_id,
            text="",
            chat_type=msg.chat_type,
            thread_id=route.thread_id,
            reply_to=msg.message_id,
            sender_id=msg.sender_id,
            sender_name=msg.sender_name,
            engine_label=_engine_label(employee.engine, employee.name),
            run_id=sent["run_id"],
            route_id=route.id,
        )

        def after() -> None:
            if seed:
                title, emp_id, engine, text = seed
                chats.generate_title_async(chat_id, emp_id, engine, title, text, "zh-CN")
            self._notify_ingested(inst.id, anchor)

        return Result(INGESTED, chat_id=chat.id, run_id=sent["run_id"], **route_log), after

    def _new_chat(self, session: Session, inst: tm.TeamChannelInstallation, owner: str) -> tm.TeamChat:
        now = iso()
        chat = tm.TeamChat(id=new_id("tch"), space_id=inst.space_id, employee_id=inst.employee_id, user_id=owner,
                           title="", status="active", created_at=now, updated_at=now)
        session.add(chat)
        session.flush()
        _publish_chat(session, chat, "chat:session_created")
        return chat

    def _issue(self, session: Session, inst: tm.TeamChannelInstallation, employee: tm.TeamEmployee, user_id: str,
               msg: InboundMessage, command: tuple[str, str]) -> Result:
        title, description = command
        if not title:  # 缺标题时附件不取（Multica resolveMedia = !issueNeedsUsage && hasMedia）
            return Result(ISSUE_USAGE, issue_usage_had_media=msg.has_media)
        attachment_ids = [self._save_media(session, inst, user_id, m) for m in msg.load_media()]
        # 标题、描述都来自外部消息，用户在 IM 里没法改短重发：超长截到上限，不让整条建任务失败
        fields = {"title": title[:512], "description": description[:LONG_TEXT_MAX], "assignee_type": "employee",
                  "assignee_id": employee.user_id, "origin_type": "channel", "origin_id": inst.id,
                  "attachment_ids": attachment_ids or None}
        try:
            with session.begin_nested():
                issue = create_issue(session, self.ctx, space_id=inst.space_id, actor_type=ACTOR_MEMBER,
                                     actor_id=user_id, fields=fields, allow_duplicate=False)
        except TeamError as error:
            if error.code != "active_duplicate_issue":
                return refused(error)
            dup = (error.data or {}).get("issue") or {}
            ident = dup.get("identifier", "")
            return Result(INGESTED, issue_identifier=ident, issue_title=dup.get("title", ""), issue_duplicate=True,
                          issue_link=issue_label(inst.space_id, dup["id"], ident) if dup.get("id") else "")
        if delivers_issue_results(inst.channel_type):
            session.add(tm.TeamChannelIssueOrigin(
                issue_id=issue.id, installation_id=inst.id, space_id=inst.space_id, external_chat_id=msg.chat_id,
                thread_id=msg.thread_id, chat_type=msg.chat_type, sender_id=msg.sender_id,
                sender_name=msg.sender_name[:128], created_at=iso()))
        ident = identifier(session, issue)
        run_id = session.scalar(select(tm.TeamRun.id).where(tm.TeamRun.issue_id == issue.id)
                                .order_by(tm.TeamRun.created_at, tm.TeamRun.id).limit(1))
        return Result(INGESTED, _route_run_id=run_id or "", issue_identifier=ident, issue_title=issue.title,
                      issue_link=issue_label(issue.space_id, issue.id, ident))

    def _save_media(self, session: Session, inst: tm.TeamChannelInstallation, user_id: str, media: Media) -> str:
        return save_blob(session, self.ctx, space_id=inst.space_id, filename=media.filename,
                         content_type=media.content_type, data=media.data, created_by_type=ACTOR_MEMBER,
                         created_by_id=user_id).id

    def _binding_url(self, session: Session, inst: tm.TeamChannelInstallation, msg: InboundMessage) -> str:
        base = self.ctx.service.public_base_url()  # 管理端「对外访问地址」，每次现取
        if not base:
            log.warning("channel binding link not sent: the public base URL is empty")
            return ""
        token = new_token("tchbind")
        session.add(tm.TeamChannelBindingToken(
            token_hash=sha256_hex(token), installation_id=inst.id, external_user_id=msg.sender_id,
            space_id=inst.space_id, expires_at=iso_after(BINDING_TOKEN_TTL_SEC), created_at=iso()))
        return f"{base}/team/channel-bind?token={token}"

    # ---------------- 回复 ----------------

    def _reply(self, msg: InboundMessage, res: Result, text: str, visible: str) -> None:
        # 绑定链接只私聊发给本人（群里发出去别人也能点）
        out = OutboundMessage(chat_id=msg.chat_id, text=text, chat_type=msg.chat_type, thread_id=msg.thread_id,
                              reply_to=msg.message_id, sender_id=msg.sender_id, sender_name=msg.sender_name,
                              quote=visible[:QUOTE_CHARS],
                              direct_user_id=msg.sender_id if res.outcome == NEEDS_BINDING and msg.chat_type == GROUP
                              else "",
                              route_id=res._route_id)
        if res.outcome in STATUS_NOTICES and msg.chat_type == GROUP:
            # 状态通知只发进会话，不引用、不 @ 这条（Multica：可能是在回之前积压的输入）
            out.reply_to = out.quote = out.sender_name = ""
        elif res.outcome in (THREAD_PROMPT, THREAD_ARCHIVED) and msg.chat_type == GROUP:
            out.sender_name = ""

        def send() -> None:
            try:
                self.supervisor.send(msg.installation_id, out)
                if out.opened_thread_id and out.route_id:
                    self._bind_opened_thread(
                        msg.installation_id, out.route_id, "", out.opened_thread_id, msg.message_id
                    )
            except Exception as error:  # noqa: BLE001 - 回执发不出去不影响消息本身
                log.warning("channel reply (%s) to %s failed: %s", res.outcome, msg.installation_id, error)

        self.spawn(send)

    # ---------------- 运行结束 → 结果发回平台 ----------------

    def on_run_status_changed(self, session: Session, run: tm.TeamRun, prev_status: str | None, **_: Any) -> None:
        if run.status not in TERMINAL or prev_status in TERMINAL:
            return
        if run.status == "failed" and will_retry(session, run):
            return  # 等重试那次的结局
        if run.chat_id:
            self._chat_result(session, run)
        elif run.issue_id:
            self._issue_result(session, run)

    def _chat_result(self, session: Session, run: tm.TeamRun) -> None:
        delivery, cursor = None, run
        while cursor is not None and delivery is None:  # 自动重试的那次沿用第一次的投递
            delivery = session.get(tm.TeamChannelRunDelivery, cursor.id)
            cursor = session.get(tm.TeamRun, cursor.retry_of_run_id) if cursor.retry_of_run_id else None
        if delivery is None or delivery.status != "pending":
            return
        if run.status == "completed":
            text = run.result_output or ""
        elif run.status == "failed":
            text = f"⚠️ {run.error or run.failure_reason or '未知错误'}"
        else:
            text = ""
        employee = session.get(tm.TeamEmployee, run.employee_id) if run.employee_id else None
        engine_label = _engine_label(employee.engine, employee.name) if employee is not None else ""
        run_id, inst_id, completed = delivery.run_id, delivery.installation_id, run.status == "completed"
        out = OutboundMessage(chat_id=delivery.external_chat_id, text=text, chat_type=delivery.chat_type,
                              thread_id=delivery.thread_id, reply_to=delivery.reply_to, sender_id=delivery.sender_id,
                              sender_name=delivery.sender_name, quote=delivery.quote, result="chat",
                              engine_label=engine_label, run_id=run_id)
        if not text.strip():
            delivery.status = "skipped"
        reply_run = run.id
        after_commit(session, lambda: self.spawn(lambda: self._deliver(run_id, inst_id, out, completed, reply_run)))

    def _issue_result(self, session: Session, run: tm.TeamRun) -> None:
        """渠道里 /issue 建的任务跑完一次：这次运行最后一条评论（或失败原因）连同评论的文件发回原会话；
        没留评论的不出声（multica fork 泛微 deliverIssueResult）。"""
        origin = session.get(tm.TeamChannelIssueOrigin, run.issue_id)
        inst = session.get(tm.TeamChannelInstallation, origin.installation_id) if origin is not None else None
        issue = session.get(tm.TeamIssue, run.issue_id)
        if inst is None or inst.status != "active" or issue is None or not delivers_issue_results(inst.channel_type):
            return
        comment = None
        if run.status == "failed":
            body = "⚠️ 执行失败" + (f"：{run.error or run.failure_reason}" if run.error or run.failure_reason else "")
        elif run.status == "completed":
            comment = session.scalars(select(tm.TeamComment).where(
                tm.TeamComment.issue_id == issue.id, tm.TeamComment.source_run_id == run.id,
                tm.TeamComment.author_type == "employee", tm.TeamComment.type == "comment",
                tm.TeamComment.deleted_at.is_(None))
                .order_by(tm.TeamComment.created_at.desc(), tm.TeamComment.id.desc())).first()
            if comment is None:
                return
            body = comment.content
            if len(body) > ISSUE_RESULT_CHARS:
                body = body[:ISSUE_RESULT_CHARS] + "…\n\n（内容较长，完整结果见任务链接）"
        else:
            return
        text = f"📋 任务 {issue_label(issue.space_id, issue.id, identifier(session, issue))}：{issue.title}\n\n{body}"
        reply_to = (
            self._resolve_thread_anchor(session, inst.id, origin.external_chat_id, origin.thread_id)
            if origin.chat_type == GROUP and origin.thread_id
            else ""
        )
        out = OutboundMessage(chat_id=origin.external_chat_id, text=text,
                              chat_type=origin.chat_type, thread_id=origin.thread_id, reply_to=reply_to,
                              sender_id=origin.sender_id, sender_name=origin.sender_name, result="issue")
        files = _file_refs(session, tm.TeamAttachment.comment_id == comment.id) if comment is not None else []
        inst_id = inst.id
        after_commit(session, lambda: self.spawn(lambda: self._send_result(inst_id, out, files)))

    def _deliver(self, run_id: str, inst_id: str, out: OutboundMessage, completed: bool, reply_run: str) -> None:
        if not out.text.strip():  # 停掉的、空回复：没东西发，回执照样收掉
            self._notify(inst_id, "on_settled", out, False)
            return
        files: list[FileRef] = []
        if completed:
            with self.ctx.session() as session:
                files = _file_refs(session, tm.TeamAttachment.run_id == reply_run,
                                   tm.TeamAttachment.chat_message_id.is_not(None),
                                   tm.TeamAttachment.uploader_type == "employee")
                text, inline = _inline_images(session, out.text, reply_run)
            out = dataclasses.replace(out, text=text)
            files += inline
        status, error = "sent", None
        try:
            self._send_result(inst_id, out, files)
        except Exception as exc:  # noqa: BLE001 - 结果在 Beatrice 对话里照样看得到，这里只记失败
            status, error = "failed", str(exc)[:2000]
            log.warning("channel delivery of run %s failed: %s", run_id, exc)
        with self.ctx.session() as session:
            row = session.get(tm.TeamChannelRunDelivery, run_id)
            if row is not None:
                row.status, row.error, row.sent_at = status, error, iso()
                if out.chat_type == GROUP and (out.opened_thread_id or row.thread_id):
                    opened_tid = out.opened_thread_id
                    if opened_tid and out.reply_to:
                        self._remember_thread_anchor(inst_id, opened_tid, out.reply_to)
                    elif row.thread_id and not row.thread_id.startswith("root:") and out.reply_to:
                        self._remember_thread_anchor(inst_id, row.thread_id, out.reply_to)
                    root_hint = row.thread_id.removeprefix("root:") if row.thread_id.startswith("root:") else out.reply_to
                    binding = self._find_thread_binding(
                        session,
                        inst_id,
                        out.chat_id,
                        opened_tid or ("" if row.thread_id.startswith("root:") else row.thread_id),
                        root_hint,
                    )
                    effective_tid = opened_tid or row.thread_id
                    if binding is not None:
                        binding.updated_at = iso()
                        effective_tid = binding.thread_id
                    if opened_tid and (not row.thread_id or row.thread_id.startswith("root:")):
                        row.thread_id = opened_tid
                    if effective_tid and not effective_tid.startswith("root:"):
                        wake_job(session, "channel-thread-archive")
        # 失败通知虽然发到了，也不是完成：只有完成的回复发出去才贴「Done」（Multica）
        self._notify(inst_id, "on_settled", out, completed and status == "sent")

    def _send_result(self, inst_id: str, out: OutboundMessage, files: list[FileRef]) -> None:
        """先发文字，再交给适配器发文件（适配器不支持就不发；文件发不出去由适配器自己告诉会话）。"""
        self.supervisor.send(inst_id, out)
        if files and delivers_files(self.supervisor.channel_type(inst_id)):
            self.supervisor.call(inst_id, "send_files", out, files, self.read_file)

    def read_file(self, blob_id: str) -> bytes:
        return read_blob(self.ctx, blob_id)

    def _notify_ingested(self, inst_id: str, anchor: OutboundMessage) -> None:
        def run() -> None:
            try:
                self.supervisor.call(inst_id, "on_ingested", anchor)
                if anchor.opened_thread_id and anchor.route_id:
                    self._bind_opened_thread(
                        inst_id, anchor.route_id, anchor.run_id, anchor.opened_thread_id, anchor.reply_to
                    )
            except Exception as error:  # noqa: BLE001
                log.warning("channel %s on_ingested failed: %s", inst_id, error)

        self.spawn(run)

    def _notify(self, inst_id: str, method: str, *args: Any) -> None:
        """调适配器的可选回执方法（表情这类锦上添花的事），失败只记日志。"""
        def run() -> None:
            try:
                self.supervisor.call(inst_id, method, *args)
            except Exception as error:  # noqa: BLE001
                log.warning("channel %s %s failed: %s", inst_id, method, error)

        self.spawn(run)

    def archive_idle_threads(self) -> float | None:
        """空闲超时后自动归档群聊话题，并向话题内发送归档提示。"""
        idle_sec = _thread_idle_archive_sec()
        if idle_sec <= 0:
            return None
        now_iso = iso()
        now_dt = parse_iso(now_iso)
        if now_dt is None:
            return None
        next_delay = float("inf")
        to_notify: list[tuple[str, OutboundMessage]] = []
        with self.ctx.session() as session:
            rows = session.execute(
                select(tm.TeamChannelChatBinding, tm.TeamChat, tm.TeamChannelInstallation)
                .join(tm.TeamChat, tm.TeamChat.id == tm.TeamChannelChatBinding.chat_id)
                .join(tm.TeamChannelInstallation, tm.TeamChannelInstallation.id == tm.TeamChannelChatBinding.installation_id)
                .where(
                    tm.TeamChannelChatBinding.chat_type == GROUP,
                    tm.TeamChannelChatBinding.thread_id != "",
                    tm.TeamChat.status == "active",
                    tm.TeamChannelInstallation.status == "active",
                )
            ).all()
            for route, chat, inst in rows:
                if not auto_group_threads(inst.channel_type) or route.thread_id.startswith("root:"):
                    continue
                running = session.scalar(select(tm.TeamRun.id).where(
                    tm.TeamRun.chat_id == chat.id,
                    tm.TeamRun.status.notin_(list(TERMINAL)),
                ).limit(1))
                pending_delivery = session.scalar(select(tm.TeamChannelRunDelivery.run_id).where(
                    tm.TeamChannelRunDelivery.installation_id == inst.id,
                    tm.TeamChannelRunDelivery.external_chat_id == route.external_chat_id,
                    tm.TeamChannelRunDelivery.thread_id == route.thread_id,
                    tm.TeamChannelRunDelivery.status == "pending",
                ).limit(1))
                if running is not None or pending_delivery is not None:
                    next_delay = min(next_delay, 60.0)
                    continue
                last_dt = parse_iso(route.updated_at) or parse_iso(chat.updated_at)
                if last_dt is None:
                    continue
                elapsed = (now_dt - last_dt).total_seconds()
                if elapsed < idle_sec:
                    next_delay = min(next_delay, max(5.0, idle_sec - elapsed))
                    continue
                chat.status = "archived"
                chat.updated_at = now_iso
                route.updated_at = now_iso
                reply_to = self._resolve_thread_anchor(session, inst.id, route.external_chat_id, route.thread_id)
                to_notify.append((
                    inst.id,
                    OutboundMessage(
                        chat_id=route.external_chat_id,
                        text=THREAD_ARCHIVED_TEXT,
                        chat_type=GROUP,
                        thread_id=route.thread_id,
                        reply_to=reply_to,
                    ),
                ))
        for inst_id, out in to_notify:
            if not out.reply_to:
                log.info("channel idle archive notice skipped (no reply anchor) inst=%s thread=%s", inst_id, out.thread_id)
                continue
            try:
                self.supervisor.send(inst_id, out)
            except Exception as error:  # noqa: BLE001
                log.warning("channel idle archive notice failed (%s): %s", inst_id, error)
        return next_delay if next_delay != float("inf") else None


_INLINE_IMAGE = re.compile(r"!\[([^\]\n]*)\]\(attachment://([0-9A-Za-z_-]+)\)")


def _inline_images(session: Session, text: str, run_id: str) -> tuple[str, list[FileRef]]:
    """回复正文里内联的图（``![..](attachment://id)``）在对话里显示成图片，没挂成附件；聊天工具认不得这种链接。
    这次运行自己传的图照附件一样发过去，正文里换成「[图片：文件名]」。别处的 id（不是这次运行传的）原样不动、不发。"""
    ids = list(dict.fromkeys(m.group(2) for m in _INLINE_IMAGE.finditer(text)))
    if not ids:
        return text, []
    blobs = {b.id: b for b in session.scalars(select(tm.TeamBlob).where(tm.TeamBlob.id.in_(ids),
                                                                      tm.TeamBlob.run_id == run_id))}

    def label(m: re.Match[str]) -> str:
        blob = blobs.get(m.group(2))
        return f"[图片：{blob.filename}]" if blob is not None else m.group(0)

    return (_INLINE_IMAGE.sub(label, text),
            [FileRef(b.id, b.filename, b.content_type, int(b.size_bytes or 0)) for i in ids if (b := blobs.get(i))])


def _file_refs(session: Session, *where: Any) -> list[FileRef]:
    return [FileRef(a.blob_id, a.filename, a.content_type, int(a.size_bytes or 0)) for a in session.scalars(
        select(tm.TeamAttachment).where(*where).order_by(tm.TeamAttachment.created_at))]


def _run_hook(session: Session, fn: Callable[..., None], inst: tm.TeamChannelInstallation, msg: InboundMessage) -> None:
    try:
        with session.begin_nested():
            fn(session, inst, msg)
    except Exception as error:  # noqa: BLE001 - 群记录这类产品元数据，坏了不能挡消息（Multica 同）
        log.warning("channel %s hook %s failed: %s", inst.id, getattr(fn, "__name__", fn), error)


def _audit(session: Session, inst: tm.TeamChannelInstallation | None, msg: InboundMessage, reason: str) -> None:
    if inst is None:
        return
    session.add(tm.TeamChannelInboundAudit(
        id=new_id("tcha"), installation_id=inst.id, space_id=inst.space_id, message_id=msg.message_id[:128],
        external_user_id=msg.sender_id[:128], reason=reason, created_at=iso()))


# ---------------------------------------------------------------------------
# 连接守护（Multica engine/supervisor.go，去掉跨副本租约）
# ---------------------------------------------------------------------------


@dataclass
class _Link:
    info: InstallationInfo
    channel: Channel
    stop: threading.Event
    thread: threading.Thread | None = None
    state: str = "connecting"
    error: str = ""


class Supervisor:
    """每个启用中、平台已有适配器的连接起一条线程：connect 阻塞期间算已连接，抛错就退避重连。"""

    def __init__(self, ctx: TeamContext) -> None:
        self.ctx = ctx
        self.handler: Callable[[InboundMessage], Result] | None = None
        self._links: dict[str, _Link] = {}
        self._lock = threading.Lock()

    def info(self, inst: tm.TeamChannelInstallation) -> InstallationInfo:
        return InstallationInfo(id=inst.id, channel_type=inst.channel_type, config=dict(inst.config_json or {}),
                                secrets=dict(inst.secrets_json or {}), updated_at=inst.updated_at)

    def reconcile(self) -> None:
        with self.ctx.session() as session:
            rows = list(session.scalars(select(tm.TeamChannelInstallation).where(
                tm.TeamChannelInstallation.status == "active",
                tm.TeamChannelInstallation.channel_type.in_(list(set(FACTORIES) & active_types(self.ctx))))))
            wanted = {row.id: self.info(row) for row in rows}
        with self._lock:
            for inst_id, link in list(self._links.items()):
                fresh = wanted.get(inst_id)
                if fresh is None or fresh.updated_at != link.info.updated_at:
                    link.stop.set()
                    del self._links[inst_id]
            for inst_id, info in wanted.items():
                if inst_id not in self._links:
                    self._start(info)

    def _start(self, info: InstallationInfo) -> None:
        link = _Link(info=info, channel=FACTORIES[info.channel_type](info, self.handler), stop=threading.Event())
        link.thread = threading.Thread(target=self._run, args=(link,), name=f"team-channel-{info.id}", daemon=True)
        self._links[info.id] = link
        link.thread.start()

    @staticmethod
    def _run(link: _Link) -> None:
        delay = 1.0

        def ready() -> None:
            link.state, link.error = "connected", ""

        while not link.stop.is_set():
            if link.state != "error":
                link.state = "connecting"
            try:
                link.channel.connect(link.stop, ready)
                delay = 1.0
            except Exception as error:  # noqa: BLE001 - 断线重连
                link.state, link.error = "error", str(error)[:500]
                log.warning("channel %s disconnected: %s", link.info.id, error)
                link.stop.wait(delay * (0.5 + random.random()))
                delay = min(delay * 2, RECONNECT_MAX_SEC)
        link.state = "stopped"

    def stop_all(self) -> None:
        with self._lock:
            for link in self._links.values():
                link.stop.set()
            self._links.clear()

    def state(self, inst: tm.TeamChannelInstallation) -> dict[str, str]:
        """界面上的连接状态：connected / connecting / error / disconnected。重连中保留上一次的错误。"""
        if inst.status != "active":
            return {"state": "disconnected", "error": ""}
        link = self._links.get(inst.id)
        if link is None:
            return {"state": "connecting", "error": ""}
        return {"state": link.state, "error": link.error}

    def call(self, inst_id: str, method: str, *args: Any) -> Any:
        """调这个连接适配器上的可选方法，没有就什么都不做。"""
        channel = self._channel(inst_id)
        fn = getattr(channel, method, None)
        return fn(*args) if callable(fn) else None

    def send(self, inst_id: str, out: OutboundMessage) -> str:
        return self._channel(inst_id).send(out)

    def channel_type(self, inst_id: str) -> str:
        link = self._links.get(inst_id)
        if link is not None:
            return link.info.channel_type
        with self.ctx.session() as session:
            inst = session.get(tm.TeamChannelInstallation, inst_id)
            return inst.channel_type if inst is not None else ""

    def _channel(self, inst_id: str) -> Channel:
        link = self._links.get(inst_id)
        if link is not None:
            return link.channel
        with self.ctx.session() as session:
            inst = session.get(tm.TeamChannelInstallation, inst_id)
            if inst is None or inst.status != "active":
                raise RuntimeError("channel installation is disconnected")
            factory = FACTORIES.get(inst.channel_type)
            if factory is None:
                raise RuntimeError(f"channel type {inst.channel_type} has no adapter")
            info = self.info(inst)
        return factory(info, None)  # 还没连上时只建一个发消息用的实例（Multica Config.Handler=nil）
