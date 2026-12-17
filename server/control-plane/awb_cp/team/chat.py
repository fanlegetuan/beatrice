"""第 17 项：与数字员工的私人对话（照 Multica handler/chat.go + service/task.go SendDirectChatMessage）。

对话只有发起人看得见（团队空间 owner/admin 也看不见），事件一律按 ``user_id`` 个人推送。
数字员工用自己的身份、在自己的工位里干活：每条用户消息入队一次 ``kind="chat"`` 运行，
领取、续接、工位由第 6 项 runs 负责；运行结束由本模块订阅 ``run.status_changed`` 写回复。

- ``POST   /team/v1/spaces/{id}/chats``                 ``{employee_id, title?, project_id?}`` 新建（要能调用该员工）
- ``GET    /team/v1/spaces/{id}/chats?status=all``      我的对话（默认只列未归档；看不见的员工的对话不列）
- ``GET    /team/v1/spaces/{id}/chats/pending``         我有运行在跑 / 排队的对话 ``[{run_id, status, chat_id}]``
- ``GET    /team/v1/chats/{id}``                        对话视图
- ``PATCH  /team/v1/chats/{id}``                        ``{title}`` 或 ``{project_id}``（二选一，project_id 可为 null）
- ``DELETE /team/v1/chats/{id}``                        永久删除，取消未结束的运行
- ``PATCH  /team/v1/chats/{id}/pin``                    ``{pinned}``
- ``PATCH  /team/v1/chats/{id}/archive``                ``{archived}``（归档后只读）
- ``POST   /team/v1/chats/{id}/messages``               ``{content, attachment_ids?, request_id?, steer?}`` → ``{message, run_id, queued, steered}``
- ``GET    /team/v1/chats/{id}/messages?before&limit``  分页（旧→新），``{messages, has_more, next_cursor}``
- ``POST   /team/v1/chats/{id}/read``                   标已读
- ``GET    /team/v1/chats/{id}/pending``                当前一轮 + 排在后面的消息
- ``GET    /team/v1/chats/{id}/draft-restores``         被取消、要退回输入框的输入 ``[{id, run_id, content}]``（一天后丢弃）
- ``DELETE /team/v1/chats/{id}/draft-restores/{rid}``   桌面放进输入框后删掉这条记录
- ``DELETE /team/v1/chats/{id}/queued?run_id=``         取消排在后面的消息（不给 run_id 就全部），返回被取消的消息内容
- ``GET    /team/v1/spaces/{id}/chat-pinned-employees``  我在这个空间置顶的常用员工 ``[{employee_id, position}]``
- ``POST   /team/v1/spaces/{id}/chat-pinned-employees``  ``{employee_id}`` 置顶（追加到末尾，最多 5 个，重复置顶幂等）
- ``DELETE /team/v1/spaces/{id}/chat-pinned-employees/{employee_id}`` 取消置顶

下一句预测（输入框灰字提示，照 Solo 的输入框推荐；事件和字段沿用 Multica 追问建议的名字 ``quick_actions``）：一轮正常回复写下后
``chat:done`` 带 ``quick_actions_pending``，提交后在后台用平台辅助模型（数字员工归属节点的 ``team_oneshot``，和起标题同一条路）
按最近几条消息预测用户的下一句话，只留 1 条，写进回复的 ``quick_actions``（``prompt`` 就是那句话）、推 ``chat:quick_actions``；
生成失败也推一次（空列表）让桌面收起占位。用户可以对最新一条回复手动重新生成（照 Multica regenerate，见下），
手动重新生成失败时带 ``failed``。

- ``POST   /team/v1/chats/{id}/quick-actions/regenerate``  ``{message_id}`` 重新预测这条回复之后的下一句；
  要能调用该员工；不是最新回复、还有一轮在跑或排队、同一对话已在生成时回 409

停止走 ``POST /team/v1/runs/{id}/cancel``：发起人停掉一轮还没产出任何执行记录的运行时，那条用户消息
删掉、内容记进 ``team_chat_draft_restores`` 并随 ``chat:done.restored`` 推给桌面；桌面放进输入框后再 DELETE 那条记录，
没来得及放（切走了对话、离线、从别处取消）就留着，下次打开这段对话再还（Multica draft restore）。已经产出过内容的写一条「Stopped.」回复。

在任务页「问员工」发起的对话，第一条消息开头是任务引用 ``[UX-16 标题](mention://issue/<id>)``，
对话视图据此给出 ``issue_id``（桌面列表标任务图标、任务页接着这段对话）。标题和普通对话一样按用户原话起，
不用任务名当标题：同一个任务下可能有好几段对话，标题要能分辨它们问的是什么。带引用的那条消息，提示词里直接附上
任务标题、状态、描述和附件清单（``prompts._referenced_issue``），评论和运行员工自己用 issue_get 取。
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import threading
from datetime import timedelta
from typing import Any

from awb_common import json_codec
from awb_cp import models as cm

from fastapi import APIRouter, Body, Depends, Query
from sqlalchemy import and_, case, delete, func, or_, select, tuple_, update
from sqlalchemy.orm import Session

from awb_cp.team import models as tm, project_access as access
from awb_cp.team import desktop_host
from awb_cp.team.core import (
    after_commit,
    ACTOR_MEMBER,
    LONG_TEXT_MAX,
    RunIdentity,
    TeamConflict,
    TeamContext,
    TeamError,
    TeamForbidden,
    TeamNotFound,
    can_invoke_employee,
    can_view_employee,
    check_len,
    deadline_delay,
    display_name,
    insert_if_absent,
    iso,
    new_id,
    now_dt,
    ok,
    parse_iso,
    publish,
    require_member,
    user_dependency,
    wake_job,
)
from awb_cp.team.delegation import redact
from awb_cp.team.issues import attachment_view
from awb_cp.team.skill_selection import SLASH_SKILL_RE
from awb_cp.team.runs import SUPPLEMENT_ACK_TIMEOUT_SEC, format_supplement, will_retry
from awb_cp.team.titles import (
    AUTO_TITLE_MESSAGE_SLICE,
    REGENERATE_ASSISTANT_SLICE,
    REGENERATE_OPENING_SLICE,
    REGENERATE_USER_SLICE,
    REGENERATE_WINDOW,
    TITLE_LANGUAGE_BY_LOCALE,
    build_auto_title_prompt,
    build_regenerate_title_prompt,
    normalize_auto_title,
    validate_title_output,
)

log = logging.getLogger("awb.cp.team.chat")

PENDING = ("queued", "deferred")
ACTIVE = ("dispatched", "running", "waiting_local_directory")
TERMINAL = ("completed", "failed", "cancelled")
#: 「引导」提上来的排队消息的优先级（聊天运行默认 2）
STEER_PRIORITY = 4
GUIDANCE_REQUEUE_PRIORITY = 3
OPEN_GUIDANCE = ("pending", "delivering", "rejected")

TITLE_MAX = 256
MAX_CONTENT = LONG_TEXT_MAX
PAGE_DEFAULT = 50
PAGE_MAX = 200
STOPPED = "Stopped."
DRAFT_RESTORE_TTL_S = 24 * 3600

_MENTION_RE = re.compile(r"\[@?([^\]]+)\]\(mention://[a-z]+/[0-9A-Za-z_\-]+\)")
_LEADING_ISSUE_RE = re.compile(r"\[([^\]]+)\]\(mention://issue/([0-9A-Za-z_\-]+)\)")
_MENTIONS_ONLY = re.compile(r"(?:\[(?:\\.|[^\]\\])*\]\(mention://[^)]+\)\s*)+")
_TITLE_INLINE_FENCE = re.compile(r"```.*?```")
_TITLE_MARKDOWN_LINK = re.compile(r"!?\[([^\]]*)\]\([^)]*\)")
_TITLE_MARKDOWN_MARKS = str.maketrans("", "", "#*`>~_")
_FALLBACK_TITLE_MAX = 30


# ---------------------------------------------------------------------------
# 下一句预测（沿用 Multica chat_quick_actions*.go 的流程和字段名）
# ---------------------------------------------------------------------------

QUICK_ACTION_MAX = 1
QUICK_ACTION_LABEL_MAX = 80
QUICK_ACTION_PROMPT_MAX = 140
QA_CONTEXT_MESSAGES = 6
QA_LATEST_BUDGET, QA_HEAD_BUDGET, QA_TAIL_BUDGET, QA_OLDER_BUDGET = 3000, 2000, 1000, 800
QA_PREVIOUS_MAX = 6
#: 全进程同时在跑的生成数上限，超了直接放弃（迟到的建议没有用，照 Multica chatQuickActionsMaxConcurrent）
QA_MAX_CONCURRENT = 16
#: 节点上辅助模型一次调用的上限；Multica 直连模型 API 只给 8 秒，我们要在节点上起一次引擎（桌面占位等 75 秒）
QA_TIMEOUT = 60

#: Multica chatQuickActionsSystemPrompt，原文照抄（team_oneshot 只收一段提示词，和对话上下文拼在一起发）
QUICK_ACTIONS_PROMPT = """You predict what the user will type next in a chat with an AI agent.
Your output is shown as grey ghost text in the user's empty input box under the
agent's latest reply. The user presses Tab to fill it in, may edit it, then sends it
to the same agent as their next message.

You write FOR THE USER, not for the agent. The prediction must be something the user
would plausibly say next — never a task the agent should perform on its own, never a
status report, never a question addressed to the user.

Quality bar:
- Return exactly 1 prediction.
- Anchor it in something concrete the latest agent reply actually mentioned — a file,
  a name, an option it listed, a caveat it raised, a next step it proposed. Never
  invent a topic the conversation did not touch.
- Never predict something the agent already did in this turn.
- Never repeat or paraphrase anything under ALREADY SUGGESTED.

Field rules:
- "label": the same text as "prompt". At most 80 characters.
- "prompt": the full message the user would send. First person, the user's own voice,
  SELF-CONTAINED — the agent only sees this text. One short sentence, at most 140
  characters.
- "primary": always true.

Language: the user message contains a LANGUAGE RULE line near the end. It is
authoritative; follow it exactly.

Output JSON only, exactly this shape:
{"actions":[{"label":"...","prompt":"...","primary":true}]}
No prose, no markdown, no code fences."""

QUICK_ACTIONS_LANGUAGE_RULE = (
    'LANGUAGE RULE: Write every "label" and "prompt" in the same language as the most recent [user] message above. '
    "Ignore the agent's reply, older messages, the system instructions, and ALREADY SUGGESTED when choosing the "
    "language. If there is no [user] message, use the latest [agent] message.")


def _truncate(value: str, max_len: int) -> str:
    return value if len(value) <= max_len else value[:max_len - 1] + "…"


def sanitize_quick_actions(candidates: Any) -> list[dict[str, Any]]:
    """Multica sanitizeChatQuickActions：最多 1 个、label 压空白去重、prompt 缺省用 label、截断、恰好一个 primary。"""
    actions: list[dict[str, Any]] = []
    seen: set[str] = set()
    primary_seen = False
    for c in candidates if isinstance(candidates, list) else []:
        if len(actions) == QUICK_ACTION_MAX:
            break
        if not isinstance(c, dict):
            continue
        label = _truncate(" ".join(str(c.get("label") or "").split()), QUICK_ACTION_LABEL_MAX)
        if not label or label.lower() in seen:
            continue
        seen.add(label.lower())
        prompt = _truncate(str(c.get("prompt") or "").strip() or label, QUICK_ACTION_PROMPT_MAX)
        primary = bool(c.get("primary")) and not primary_seen
        primary_seen = primary_seen or primary
        actions.append({"label": redact(label), "prompt": redact(prompt), "primary": primary})
    if actions and not primary_seen:
        actions[0]["primary"] = True
    return actions


def _unmarshal_actions(raw: str) -> list[dict[str, Any]] | None:
    try:
        data = json_codec.loads(raw)
    except ValueError:
        return None
    if isinstance(data, dict) and isinstance(data.get("actions"), list):
        return sanitize_quick_actions(data["actions"])
    return sanitize_quick_actions(data) if isinstance(data, list) else None


def parse_quick_actions(raw: str) -> list[dict[str, Any]]:
    """Multica parseChatQuickActionsOutput：先整段，再代码块里面，最后最外层方括号；都不行就没有建议。"""
    raw = (raw or "").strip()
    if not raw:
        return []
    fence = re.search(r"```[^\n]*\n(.*?)```", raw, re.S)
    for candidate in (raw, fence.group(1).strip() if fence else ""):
        if candidate and (actions := _unmarshal_actions(candidate)) is not None:
            return actions
    start, end = raw.find("["), raw.rfind("]")
    return (_unmarshal_actions(raw[start:end + 1]) or []) if 0 <= start < end else []


def render_quick_actions_context(msgs: list[tm.TeamChatMessage], previous: list[str]) -> str:
    """Multica renderChatQuickActionsContext：最后一条（要配建议的回复）留头尾，更早的只留开头。"""
    lines = ["CONVERSATION (oldest first):"]
    for i, msg in enumerate(msgs):
        content = (msg.content or "").strip()
        if i == len(msgs) - 1:
            if len(content) > QA_LATEST_BUDGET:
                content = content[:QA_HEAD_BUDGET] + "\n…[truncated]…\n" + content[-QA_TAIL_BUDGET:]
        elif len(content) > QA_OLDER_BUDGET:
            content = content[:QA_OLDER_BUDGET] + "…"
        lines.append(f"[{'user' if msg.role == 'user' else 'agent'}]: {plain_mentions(content)}")
    lines += ["", "ALREADY SUGGESTED (do not repeat or paraphrase):"]
    lines += [f"- {label}" for label in previous] or ["(none)"]
    lines += ["", QUICK_ACTIONS_LANGUAGE_RULE, "", "Predict the user's next message after the latest agent reply."]
    return "\n".join(lines)


def _is_plain_reply(msg: tm.TeamChatMessage | None) -> bool:
    """能配建议的回复：正常结束、有正文（失败 / 停止的不配，照 Multica 只认 message_kind=message）。"""
    return (msg is not None and msg.role == "assistant" and not msg.failure_reason and bool((msg.content or "").strip())
            and msg.content != STOPPED)


def plain_mentions(content: str) -> str:
    """提及、选的技能换成名字（起标题用，不让 mention:// / slash:// 链接进标题）。"""
    content = SLASH_SKILL_RE.sub(lambda m: "/" + m.group(1), content)
    return _MENTION_RE.sub(r"\1", content)


def fallback_title(content: str) -> str:
    """取首行正文作占位标题。全是提及时，保留第一行的提及名称。"""
    lines = [line.strip() for line in content.splitlines() if line.strip()]
    if not lines:
        return ""
    line = next((line for line in lines if not _MENTIONS_ONLY.fullmatch(line)), lines[0])
    line = _TITLE_INLINE_FENCE.sub(" ", line).translate(_TITLE_MARKDOWN_MARKS)
    title = normalize_auto_title(_TITLE_MARKDOWN_LINK.sub(r"\1", plain_mentions(line)))
    return title if len(title) <= _FALLBACK_TITLE_MAX else title[:_FALLBACK_TITLE_MAX - 1].rstrip() + "…"


def title_locale(body: dict[str, Any]) -> str:
    """起标题要的界面语言，由桌面传入（与 Solo 一样跟界面设置走）。缺了或不认识直接报错。"""
    locale = body.get("locale")
    if locale not in TITLE_LANGUAGE_BY_LOCALE:
        raise TeamError("locale is required", "team_invalid")
    return locale


def leading_issue_ref(content: str | None) -> tuple[str, str] | None:
    """第一条消息开头的任务引用 → (任务 id, 引用文字「UX-16 标题」)。"""
    m = _LEADING_ISSUE_RE.match((content or "").lstrip())
    return (m.group(2), " ".join(m.group(1).split())) if m else None


def leading_issue_id(content: str | None) -> str | None:
    ref = leading_issue_ref(content)
    return ref[0] if ref else None


# ---------------------------------------------------------------------------
# 视图
# ---------------------------------------------------------------------------


def _attachments(session: Session, message_ids: list[str]) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    if not message_ids:
        return out
    for row in session.scalars(select(tm.TeamAttachment).where(tm.TeamAttachment.chat_message_id.in_(message_ids))
                               .order_by(tm.TeamAttachment.created_at)):
        out.setdefault(row.chat_message_id or "", []).append(attachment_view(row))
    return out


def message_views(session: Session, rows: list[tm.TeamChatMessage]) -> list[dict[str, Any]]:
    atts = _attachments(session, [r.id for r in rows])
    run_ids = {r.run_id for r in rows if r.run_id}
    runs: dict[str, tm.TeamRun] = {}
    native: set[str] = set()
    if run_ids:
        runs = {run.id: run for run in session.scalars(select(tm.TeamRun).where(tm.TeamRun.id.in_(run_ids)))}
        native = set(session.scalars(select(tm.TeamChatEventBatch.run_id).where(
            tm.TeamChatEventBatch.run_id.in_(run_ids)).distinct()))
    out = []
    for r in rows:
        context = (runs[r.run_id].context_json or {}) if r.run_id in runs else {}
        out.append({
            "id": r.id, "chat_id": r.chat_id, "role": r.role, "content": r.content, "run_id": r.run_id,
            "failure_reason": r.failure_reason, "failure_dismissed": r.failure_dismissed_at is not None,
            "elapsed_ms": r.elapsed_ms, "created_at": r.created_at,
            "attachments": atts.get(r.id, []), "quick_actions": r.quick_actions_json or [],
            "wakeup_id": context.get("chat_wakeup_id"),
            "file_snapshot": context.get("file_snapshot"),
            "file_snapshot_end": context.get("file_snapshot_end"),
            "native_output": bool(r.run_id and r.run_id in native),
        })
    return out


def _snapshot_legacy_submissions(session: Session, receipts: list[tm.TeamChatSubmission]) -> None:
    messages = list(session.scalars(select(tm.TeamChatMessage).where(
        tm.TeamChatMessage.id.in_({receipt.message_id for receipt in receipts}))))
    views = {(view["chat_id"], view["id"]): view for view in message_views(session, messages)}
    for receipt in receipts:
        receipt.message_json = {"legacy_request_hash": True, "message": views.get((receipt.chat_id, receipt.message_id))}


def backfill_chat_submissions(session: Session) -> None:
    """冻结升级时还可恢复的旧回执，保留旧提交键的校验方式。"""
    S = tm.TeamChatSubmission
    page = select(S).where(S.message_json.is_(None)).order_by(S.chat_id, S.request_id).limit(200)
    cursor: tuple[str, str] | None = None
    while True:
        query = page if cursor is None else page.where(tuple_(S.chat_id, S.request_id) > cursor)
        receipts = list(session.scalars(query))
        if not receipts:
            return
        _snapshot_legacy_submissions(session, receipts)
        cursor = receipts[-1].chat_id, receipts[-1].request_id


def _employee_map(session: Session, chats: list[tm.TeamChat]) -> dict[str, tm.TeamEmployee]:
    employee_ids = {chat.employee_id for chat in chats}
    if not employee_ids:
        return {}
    return {row.user_id: row for row in session.scalars(
        select(tm.TeamEmployee).where(tm.TeamEmployee.user_id.in_(employee_ids)))}


def _employee_owners(session: Session, employees: list[tm.TeamEmployee]) -> list[cm.User]:
    """调用方须保留返回值：SQLAlchemy 的 identity map 对干净对象只持弱引用。"""
    owner_ids = {employee.owner_id for employee in employees if employee.owner_id}
    return list(session.scalars(select(cm.User).where(cm.User.id.in_(owner_ids)))) if owner_ids else []


def _chat_members(session: Session, chats: list[tm.TeamChat],
                  employees: dict[str, tm.TeamEmployee]) -> list[tm.TeamMember]:
    """只批量读本页权限判断会用的成员；强引用仅活在调用方的本次请求内。"""
    keys = {(employee.space_id, chat.user_id) for chat in chats
            if (employee := employees.get(chat.employee_id)) is not None}
    if not keys:
        return []
    return list(session.scalars(select(tm.TeamMember).where(
        tuple_(tm.TeamMember.space_id, tm.TeamMember.user_id).in_(keys))))


def chat_views(session: Session, chats: list[tm.TeamChat],
               employees: dict[str, tm.TeamEmployee] | None = None) -> list[dict[str, Any]]:
    """整页对话一次算完：最后一条、首条用户消息、未读数各一条批量 SQL，不再每个对话查一遍。"""
    if not chats:
        return []
    if employees is None:
        employees = _employee_map(session, chats)
    # 两份强引用必须覆盖整个组装过程，否则后续 session.get 会重新逐行发 SQL。
    owners = _employee_owners(session, list(employees.values()))
    members = _chat_members(session, chats, employees)
    invokable: dict[tuple[str, str], bool] = {}
    for chat in chats:
        key = (chat.employee_id, chat.user_id)
        if key not in invokable:
            employee = employees.get(chat.employee_id)
            invokable[key] = bool(employee) and can_invoke_employee(
                session, employee, actor_type=ACTOR_MEMBER, actor_id=chat.user_id)
    M = tm.TeamChatMessage
    chat_ids = [chat.id for chat in chats]
    bounds = session.execute(
        select(M.chat_id, func.min(case((M.role == "user", M.created_at))), func.max(M.created_at))
        .where(M.chat_id.in_(chat_ids)).group_by(M.chat_id)).all()
    first_at = {chat_id: first for chat_id, first, _last in bounds}
    last_at = {chat_id: last for chat_id, _first, last in bounds}
    firsts: dict[str, tm.TeamChatMessage] = {}
    lasts: dict[str, tm.TeamChatMessage] = {}
    stamps = {stamp for stamp in (*first_at.values(), *last_at.values()) if stamp}
    if stamps:
        # 时间相同的消息可能不止一条：再按 id 取最大的那条，和原来 order_by(created_at, id) 的口径一致
        for row in session.scalars(select(M).where(M.chat_id.in_(chat_ids), M.created_at.in_(stamps))):
            if row.role == "user" and first_at.get(row.chat_id) == row.created_at:
                if row.chat_id not in firsts or row.id > firsts[row.chat_id].id:
                    firsts[row.chat_id] = row
            if last_at.get(row.chat_id) == row.created_at:
                if row.chat_id not in lasts or row.id > lasts[row.chat_id].id:
                    lasts[row.chat_id] = row
    C = tm.TeamChat
    unread_rows = session.execute(
        select(M.chat_id, func.count()).join(C, C.id == M.chat_id).where(
            M.chat_id.in_(chat_ids), M.role == "assistant",
            or_(C.last_read_at.is_(None), M.created_at > C.last_read_at)).group_by(M.chat_id)).all()
    unread = {chat_id: int(count) for chat_id, count in unread_rows}
    out = []
    for chat in chats:
        employee = employees.get(chat.employee_id)
        last = lasts.get(chat.id)
        first = firsts.get(chat.id)
        count = unread.get(chat.id, 0)
        out.append({
            "id": chat.id,
            "space_id": chat.space_id,
            "employee_id": chat.employee_id,
            "employee_name": employee.name if employee else "",
            "employee_archived": bool(employee is None or employee.archived_at),
            "can_invoke": invokable[(chat.employee_id, chat.user_id)],
            "user_id": chat.user_id,
            "title": chat.title,
            "project_id": chat.project_id,
            "generation": chat.generation,
            "resume_anchor": chat.resume_anchor_json,
            "revision": chat.revision,
            "high_watermark": int(chat.high_watermark or 0),
            "issue_id": leading_issue_id(first.content if first else None),
            "status": chat.status,
            "pinned": bool(chat.pinned_at),
            "pinned_at": chat.pinned_at,
            "has_unread": count > 0,
            "unread_count": count,
            "last_message": {"role": last.role, "content": last.content[:200],
                             "failure_reason": None if last.failure_dismissed_at else last.failure_reason,
                             "created_at": last.created_at} if last else None,
            "last_read_at": chat.last_read_at,
            "created_at": chat.created_at,
            "updated_at": chat.updated_at,
        })
    return out


def chat_view(session: Session, chat: tm.TeamChat) -> dict[str, Any]:
    views = chat_views(session, [chat])
    return views[0] if views else {}


def _publish_chat(session: Session, chat: tm.TeamChat, event_type: str, payload: dict[str, Any] | None = None) -> None:
    body = payload if payload is not None else {"chat_id": chat.id, "chat": chat_view(session, chat)}
    # 对话事件只发给主人，且投递时要求他仍在这个空间里（core.EventHub.deliver）；事件和载荷顶层都带所属空间
    publish(session, event_type, {**body, "space_id": chat.space_id},
            space_id=chat.space_id, user_id=chat.user_id, actor_type=ACTOR_MEMBER, actor_id=chat.user_id)


def _touch(chat: tm.TeamChat) -> None:
    chat.updated_at = iso()


# ---------------------------------------------------------------------------
# 读取与权限
# ---------------------------------------------------------------------------


def own_chat(session: Session, chat_id: str, user_id: str, *, for_update: bool = False) -> tm.TeamChat:
    """只有对话主人能碰，管理员也不行：别人的对话 403（Multica loadChatSessionForUser）；对员工失去查看权限时
    403（gateChatSessionForUser）。空间外的人 404。"""
    chat = session.get(tm.TeamChat, chat_id, with_for_update=for_update)
    if chat is None:
        raise TeamNotFound("chat not found", "team_chat_not_found")
    require_member(session, chat.space_id, user_id)
    if chat.user_id != user_id:
        raise TeamForbidden("not your chat", "team_chat_forbidden")
    employee = session.get(tm.TeamEmployee, chat.employee_id)
    if employee is None or not can_view_employee(session, employee, user_id):
        raise TeamForbidden("you no longer have access to this digital employee", "team_chat_access_revoked")
    return chat


def _unread_by_chat(session: Session, user_id: str, space_id: str | None = None) -> dict[str, dict[str, int]]:
    C, M, S = tm.TeamChat, tm.TeamChatMessage, tm.TeamMember
    unread = and_(M.role == "assistant", or_(C.last_read_at.is_(None), M.created_at > C.last_read_at))
    q = (select(C.space_id, C.id, C.employee_id, func.count()).join(M, M.chat_id == C.id)
         .where(C.user_id == user_id, C.status == "active", unread,
                C.space_id.in_(select(S.space_id).where(S.user_id == user_id)))
         .group_by(C.space_id, C.id, C.employee_id))
    if space_id is not None:
        q = q.where(C.space_id == space_id)
    out: dict[str, dict[str, int]] = {}
    visibility: dict[str, bool] = {}
    for sid, chat_id, employee_id, count in session.execute(q):
        if employee_id not in visibility:
            employee = session.get(tm.TeamEmployee, employee_id)
            visibility[employee_id] = employee is not None and can_view_employee(session, employee, user_id)
        if visibility[employee_id]:
            out.setdefault(sid, {})[chat_id] = int(count)
    return out


def chat_runs(session: Session, chat_id: str, statuses: tuple[str, ...]) -> list[tm.TeamRun]:
    """与领取同序：已领出去的在前，其余按优先级（「引导」提上来的）再按创建时间。"""
    rows = session.scalars(select(tm.TeamRun).where(tm.TeamRun.chat_id == chat_id, tm.TeamRun.status.in_(statuses)))
    return sorted(rows, key=lambda r: (r.status not in ACTIVE, -r.priority, r.created_at, r.id))


def _user_messages_of(session: Session, run_id: str) -> list[tm.TeamChatMessage]:
    return list(session.scalars(select(tm.TeamChatMessage).where(
        tm.TeamChatMessage.run_id == run_id, tm.TeamChatMessage.role == "user").order_by(tm.TeamChatMessage.created_at)))


def _can_supplement(session: Session, chat: tm.TeamChat, run: tm.TeamRun) -> bool:
    if (run.status != "running" or chat.status != "active" or
            (run.context_json or {}).get("generation") != chat.generation or _channel_binding(session, chat) is not None):
        return False
    employee = session.get(tm.TeamEmployee, chat.employee_id)
    return bool(employee and can_invoke_employee(session, employee, actor_type=ACTOR_MEMBER, actor_id=chat.user_id))


def has_open_guidance(session: Session, chat_id: str) -> bool:
    return session.scalar(select(tm.TeamChatGuidance.message_id).where(
        tm.TeamChatGuidance.chat_id == chat_id, tm.TeamChatGuidance.status.in_(OPEN_GUIDANCE),
    ).limit(1)) is not None


def pending_view(session: Session, chat: tm.TeamChat) -> dict[str, Any]:
    """Multica GetPendingChatTask：最早一条未结束的是当前一轮，后面排队的带上各自的用户消息。"""
    runs = chat_runs(session, chat.id, PENDING + ACTIVE)
    if not runs:
        return {"run_id": None, "status": None, "queued": [], "can_supplement": False}
    head = runs[0]
    queued = []
    for run in runs[1:]:
        msgs = _user_messages_of(session, run.id)
        wakeup_id = (run.context_json or {}).get("chat_wakeup_id")
        queued.append({"run_id": run.id, "status": run.status, "created_at": run.created_at,
                       "message_id": msgs[0].id if msgs else None, "wakeup_id": wakeup_id,
                       "content": run.trigger_summary if wakeup_id else "\n\n".join(m.content for m in msgs)})
    return {"run_id": head.id, "status": head.status, "created_at": head.created_at,
            "started_at": head.started_at, "wait_reason": head.wait_reason, "queued": queued,
            "can_supplement": _can_supplement(session, chat, head)}


def history_page(session: Session, chat_id: str, *, before: str | None, limit: int,
                 since: str | None = None) -> dict[str, Any]:
    """``since``：只要这段上下文里的，即这之后发的用户消息、以及回答它们的那几轮运行的回复（Multica
    ListChatMessagesPageForChannelContext：回复跟着它那一轮走，晚到的旧回复不算进来）。"""
    limit = max(1, min(int(limit or PAGE_DEFAULT), PAGE_MAX))
    q = select(tm.TeamChatMessage).where(tm.TeamChatMessage.chat_id == chat_id)
    if since:
        M = tm.TeamChatMessage
        turns = select(M.run_id).where(M.chat_id == chat_id, M.role == "user", M.created_at >= since,
                                       M.run_id.is_not(None))
        q = q.where(((M.role == "user") & (M.created_at >= since)) | ((M.role != "user") & M.run_id.in_(turns)))
    if before:
        anchor = session.get(tm.TeamChatMessage, before)
        if anchor is None or anchor.chat_id != chat_id:
            raise TeamError("before must be a message id of this chat", "team_chat_bad_cursor")
        q = q.where((tm.TeamChatMessage.created_at < anchor.created_at)
                    | ((tm.TeamChatMessage.created_at == anchor.created_at) & (tm.TeamChatMessage.id < anchor.id)))
    rows = list(session.scalars(q.order_by(tm.TeamChatMessage.created_at.desc(), tm.TeamChatMessage.id.desc())
                                .limit(limit + 1)))
    has_more = len(rows) > limit
    rows = rows[:limit]
    rows.reverse()
    return {"messages": message_views(session, rows), "has_more": has_more,
            "next_cursor": rows[0].id if has_more and rows else None}


def _str(value: Any, field: str, max_len: int, *, required: bool = False, trim: bool = True) -> str:
    if value is None:
        value = ""
    if not isinstance(value, str):
        raise TeamError(f"{field} must be a string", "team_invalid")
    if trim:
        value = value.strip()
    if required and not value:
        raise TeamError(f"{field} is required", "team_invalid")
    if len(value) > max_len:
        raise TeamError(f"{field} is too long", "team_invalid")
    return value


def _project_id(session: Session, space_id: str, value: Any, user_id: str, employee_id: str) -> str | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise TeamError("project_id must be a string or null", "team_invalid")
    project = session.get(tm.TeamProject, value)
    employee = session.get(tm.TeamEmployee, employee_id)
    principals = access.employee_principals(employee, user_id) if employee else ()
    if project is None or project.space_id != space_id or not access.project_visible(session, project, principals):
        raise TeamNotFound("project not found", "team_project_not_found")
    return project.id


def _bind_attachments(session: Session, chat: tm.TeamChat, message: tm.TeamChatMessage, blob_ids: Any, *,
                      uploader_type: str, uploader_id: str, run_id: str | None = None) -> None:
    if not blob_ids:
        return
    if not isinstance(blob_ids, list):
        raise TeamError("attachment_ids must be an array of blob ids", "team_invalid")
    for blob_id in dict.fromkeys(map(str, blob_ids)):
        blob = session.get(tm.TeamBlob, blob_id)
        if blob is None or blob.space_id != chat.space_id or not access.allows_blob(
                session, blob, access.for_actor(session, uploader_type, uploader_id, run_id),
                chat_user_id=chat.user_id):
            raise TeamError(f"attachment {blob_id} not found in this team space", "team_attachment_not_found")
        session.add(tm.TeamAttachment(
            id=new_id("tatt"), space_id=chat.space_id, blob_id=blob.id, chat_message_id=message.id, run_id=run_id,
            uploader_type=uploader_type, uploader_id=uploader_id, filename=blob.filename,
            content_type=blob.content_type, size_bytes=blob.size_bytes, created_at=iso(),
            image_width=blob.image_width, image_height=blob.image_height,
        ))


def require_chat_writable(session: Session, chat: tm.TeamChat, user_id: str, *,
                          allow_archived_chat: bool = False) -> tm.TeamEmployee:
    """能往这段对话里继续写（发消息、回退、改写、回答交互）：对话没归档、员工没归档、这个人现在还能调用它。
    ``allow_archived_chat`` 给分叉用：归档的对话可以分叉出新对话接着聊。"""
    if chat.status != "active" and not allow_archived_chat:
        raise TeamConflict("chat is archived", "team_chat_archived")
    employee = session.get(tm.TeamEmployee, chat.employee_id)
    if employee is None or employee.archived_at:
        raise TeamConflict("this digital employee is archived", "team_chat_employee_archived")
    if not can_invoke_employee(session, employee, actor_type=ACTOR_MEMBER, actor_id=user_id):
        raise TeamForbidden("you cannot invoke this digital employee", "invocation_not_allowed")
    return employee


# ---------------------------------------------------------------------------
# 服务
# ---------------------------------------------------------------------------


class ChatService:
    def __init__(self, ctx: TeamContext) -> None:
        self.ctx = ctx
        self._qa_lock = threading.Lock()
        #: 正在预测下一句的对话（同一对话同时只跑一次，照 Multica quickActionsInFlight）
        self._qa_chats: set[str] = set()

    def send(self, session: Session, chat: tm.TeamChat, user_id: str, content: str,
             attachment_ids: Any = None, *, force_fresh: bool = False, member_input: bool = False,
             steer: bool = False) -> dict[str, Any]:
        """Multica SendDirectChatMessage：同一事务里复核、判断是否排在前一轮后面、入队、写用户消息。"""
        check_len(content, "content", MAX_CONTENT)  # 重新编辑后发送、IM 转进来的消息也走这里
        employee = require_chat_writable(session, chat, user_id)
        runs = self.ctx.services.get("runs")
        if runs is None:
            raise TeamError("runs are not available", "team_runs_unavailable", status=503)
        current = chat_runs(session, chat.id, PENDING + ACTIVE)
        guidance_run = current[0] if (
            steer and member_input and current and not attachment_ids and "](slash://skill/" not in content
            and _can_supplement(session, chat, current[0])
        ) else None
        queued = guidance_run is None and (bool(current) or has_open_guidance(session, chat.id))
        prior_user = int(session.scalar(select(func.count()).select_from(tm.TeamChatMessage).where(
            tm.TeamChatMessage.chat_id == chat.id, tm.TeamChatMessage.role == "user")) or 0)
        had_user_message = prior_user > 0
        message = tm.TeamChatMessage(id=new_id("tcmsg"), chat_id=chat.id, role="user", content=content, created_at=iso())
        session.add(message)
        _bind_attachments(session, chat, message, attachment_ids, uploader_type=ACTOR_MEMBER, uploader_id=user_id)
        session.flush()
        if guidance_run is not None:
            message.run_id = guidance_run.id
            if device := desktop_host.device_for(user_id):
                context = guidance_run.context_json or {}
                bindings = {**context.get("guidance_host_devices", {}), message.id: device}
                guidance_run.context_json = {**context, "guidance_host_devices": bindings}
            session.add(tm.TeamChatGuidance(
                message_id=message.id, chat_id=chat.id, run_id=guidance_run.id, author_id=user_id,
                status="pending", created_at=message.created_at, updated_at=message.created_at,
            ))
        else:
            result = runs.enqueue(session, employee_id=chat.employee_id, kind="chat", chat_id=chat.id,
                                  trigger_source="chat", originator_user_id=user_id, force_fresh_session=force_fresh,
                                  context={"member_chat_message_id": message.id} if member_input else None)
            if not result.get("run_id"):
                raise TeamConflict("this digital employee cannot take the message right now",
                                   result.get("reason") or "team_chat_blocked")
            message.run_id = result["run_id"]
        title_seed = None
        if not had_user_message and not chat.title:
            # 占位标题是 CAS 的期望值；AI 起名只在它仍是占位时覆盖（和 Solo 一样，失败就留占位，不再重试）。
            # 任务引用只决定 issue_id，不参与标题。
            chat.title = fallback_title(content)
            title_seed = (chat.title, employee.user_id, employee.engine, content)
        _touch(chat)
        view = message_views(session, [message])[0]
        _publish_chat(session, chat, "chat:message", {"chat_id": chat.id, "message": view})
        _publish_chat(session, chat, "chat:session_updated")
        return {"message": view, "run_id": message.run_id, "queued": queued,
                "steered": guidance_run is not None, "title_seed": title_seed}

    def submit(self, session: Session, chat: tm.TeamChat, user_id: str, content: str, attachment_ids: list[str],
               request_id: str | None, *, steer: bool = False) -> dict[str, Any]:
        """调用方先锁定这段对话，回执和入队一起提交。重试只回原来的接收结果。"""
        if request_id is not None:
            employee = session.get(tm.TeamEmployee, chat.employee_id)
            if employee is None or not can_invoke_employee(session, employee, actor_type=ACTOR_MEMBER,
                                                           actor_id=user_id, allow_archived=True):
                raise TeamForbidden("you cannot invoke this digital employee", "invocation_not_allowed")
            receipt = session.get(tm.TeamChatSubmission, (chat.id, request_id))
            snapshot = receipt.message_json if receipt is not None else None
            legacy_receipt = receipt is not None and (snapshot is None or snapshot.get("legacy_request_hash") is True)
            payload = [content.strip(), attachment_ids] if legacy_receipt else [content, sorted(set(attachment_ids))]
            # Old receipts and pending local retries predate the steer flag.
            if steer and (receipt is None or (snapshot and "steered" in snapshot)):
                payload.append(True)
            request_hash = hashlib.sha256(json.dumps(payload).encode("utf-8")).hexdigest()
            if receipt is not None:
                if receipt.request_hash != request_hash:
                    raise TeamConflict("request_id was already used for a different message", "team_chat_submission_conflict")
                if snapshot is None:
                    _snapshot_legacy_submissions(session, [receipt])
                    snapshot = receipt.message_json
                view = snapshot.get("message") if legacy_receipt or snapshot.get("message") else snapshot
                return {"message": view, "run_id": receipt.run_id, "queued": receipt.queued,
                        "steered": bool(snapshot.get("steered")), "title_seed": None}
        if not content.strip() and not attachment_ids:
            raise TeamError("content or attachment_ids is required", "team_invalid")
        result = self.send(session, chat, user_id, content, attachment_ids, member_input=True, steer=steer)
        if request_id is not None:
            session.add(tm.TeamChatSubmission(chat_id=chat.id, request_id=request_id, request_hash=request_hash,
                                              message_id=result["message"]["id"], run_id=result["run_id"],
                                              queued=result["queued"], message_json={"message": result["message"], "steered": result["steered"]}))
        return result

    def guidance_commands(self, session: Session, node_id: str, reported: dict[str, str]) -> list[dict[str, Any]]:
        rows = session.execute(select(tm.TeamChatGuidance, tm.TeamChatMessage).join(
            tm.TeamRun, tm.TeamRun.id == tm.TeamChatGuidance.run_id,
        ).join(tm.TeamChatMessage, tm.TeamChatMessage.id == tm.TeamChatGuidance.message_id).where(
            tm.TeamRun.node_id == node_id, tm.TeamRun.status == "running",
            tm.TeamChatGuidance.run_id.in_(reported), tm.TeamChatGuidance.status.in_(OPEN_GUIDANCE),
        ).order_by(tm.TeamChatGuidance.created_at, tm.TeamChatGuidance.message_id))
        commands = []
        seen = set()
        for row, message in rows:
            if row.run_id in seen:
                continue
            seen.add(row.run_id)
            row = session.get(tm.TeamChatGuidance, row.message_id, with_for_update={"skip_locked": True},
                              populate_existing=True)
            if row is None or row.status != "pending":
                continue
            chat = session.get(tm.TeamChat, row.chat_id)
            run = session.get(tm.TeamRun, row.run_id)
            if chat is None or run is None or not _can_supplement(session, chat, run):
                row.status, row.updated_at = "rejected", iso()
                wake_job(session, "chat-guidance")
                continue
            row.status, row.updated_at = "delivering", iso()
            wake_job(session, "chat-guidance")
            commands.append({"type": "steer", "run_id": row.run_id, "supplement_id": row.message_id,
                             "text": format_supplement(display_name(session, row.author_id), message.content)})
        return commands

    def ack_guidance(self, session: Session, node_id: str, message_id: str, delivered: bool) -> dict[str, str] | None:
        row = session.get(tm.TeamChatGuidance, message_id, with_for_update=True, populate_existing=True)
        if row is None:
            return None
        run = session.get(tm.TeamRun, row.run_id)
        if run is None or run.node_id != node_id:
            raise TeamNotFound("supplement not found", "team_supplement_not_found")
        if row.status == "delivering":
            row.status, row.updated_at = ("delivered" if delivered else "rejected"), iso()
            wake_job(session, "chat-guidance")
            chat = session.get(tm.TeamChat, row.chat_id)
            if chat is not None:
                _publish_chat(session, chat, "chat:guidance", {"chat_id": chat.id, "message_id": message_id,
                                                               "status": row.status, "run_id": row.run_id})
        return {"id": message_id, "status": row.status}

    @staticmethod
    def _guidance_due(cutoff: str):
        G = tm.TeamChatGuidance
        return select(G.chat_id).join(tm.TeamRun, tm.TeamRun.id == G.run_id).where(or_(
            G.status == "rejected",
            (G.status == "pending") & tm.TeamRun.status.in_(TERMINAL),
            (G.status == "delivering") & (G.updated_at <= cutoff),
        )).distinct()

    def settle_guidance(self) -> float | None:
        cutoff = iso(now_dt() - timedelta(seconds=SUPPLEMENT_ACK_TIMEOUT_SEC))
        with self.ctx.session() as session:
            ids = list(session.scalars(self._guidance_due(cutoff).limit(100)))
        for chat_id in ids:
            with self.ctx.session() as session:
                chat = session.get(tm.TeamChat, chat_id, with_for_update=True, populate_existing=True)
                if chat is not None:
                    self._requeue_guidance(session, chat, cutoff)
        with self.ctx.session() as session:
            # Open guidance can be blocked by an earlier message or an active chat command.
            if session.scalar(self._guidance_due(cutoff).limit(1)) is not None:
                return 2.0
            G = tm.TeamChatGuidance
            oldest = parse_iso(session.scalar(select(func.min(G.updated_at))
                .join(tm.TeamRun, tm.TeamRun.id == G.run_id).where(G.status == "delivering")))
        return deadline_delay(oldest + timedelta(seconds=SUPPLEMENT_ACK_TIMEOUT_SEC)) if oldest else None

    def _requeue_guidance(self, session: Session, chat: tm.TeamChat, cutoff: str) -> None:
        rows = session.execute(select(tm.TeamChatGuidance, tm.TeamRun).join(
            tm.TeamRun, tm.TeamRun.id == tm.TeamChatGuidance.run_id,
        ).where(tm.TeamChatGuidance.chat_id == chat.id, tm.TeamChatGuidance.status.in_(OPEN_GUIDANCE))
            .order_by(tm.TeamChatGuidance.created_at, tm.TeamChatGuidance.message_id))
        for row, run in rows:
            row = session.get(tm.TeamChatGuidance, row.message_id, with_for_update=True, populate_existing=True)
            if row is None or row.status not in OPEN_GUIDANCE:
                continue
            if ((row.status == "pending" and run.status not in TERMINAL) or
                    (row.status == "delivering" and row.updated_at > cutoff)):
                break
            message = session.get(tm.TeamChatMessage, row.message_id)
            try:
                require_member(session, chat.space_id, row.author_id)
                require_chat_writable(session, chat, row.author_id)
                if (message is None or row.author_id != chat.user_id or
                        (run.context_json or {}).get("generation") != chat.generation):
                    raise TeamConflict("chat changed", "team_chat_stale_generation")
                device = (run.context_json or {}).get("guidance_host_devices", {}).get(message.id)
                with desktop_host.restore_device(row.author_id, device):
                    result = self.ctx.services["runs"].enqueue(
                        session, employee_id=chat.employee_id, kind="chat", chat_id=chat.id,
                        trigger_source="chat", originator_user_id=row.author_id, priority=GUIDANCE_REQUEUE_PRIORITY,
                        context={"member_chat_message_id": message.id},
                    )
            except TeamConflict as error:
                if error.code == "team_chat_command_pending":
                    break
                result = {}
            except (TeamForbidden, TeamNotFound):
                result = {}
            next_run_id = result.get("run_id")
            row.status, row.updated_at = ("requeued" if next_run_id else "failed"), iso()
            if next_run_id:
                message.run_id = next_run_id
            _publish_chat(session, chat, "chat:guidance", {"chat_id": chat.id, "message_id": row.message_id,
                                                           "status": row.status, "run_id": next_run_id})

    # ---------------- 标题 ----------------

    def generate_title(self, chat_id: str, employee_id: str, engine: str, expected_title: str, text: str,
                       locale: str) -> bool:
        """用平台辅助模型起标题（数字员工归属节点的 team_oneshot）；失败留占位。CAS：期间被改名就不覆盖。"""
        message = text.strip()[:AUTO_TITLE_MESSAGE_SLICE]
        if not message:
            return False
        assignment = self.ctx.store.get_user_assignment(employee_id)
        if assignment is None:
            log.warning("chat title skipped for %s: employee has no home execution node", chat_id)
            return False
        try:
            result = self.ctx.node_call(str(assignment["node_id"]), "team_oneshot",
                                        {"engine": engine, "prompt": build_auto_title_prompt(message, locale),
                                         "user_id": employee_id}, timeout=60)
        except Exception as error:  # noqa: BLE001 - 起标题是锦上添花，失败就留占位（但要留下原因）
            log.warning("chat title generation failed for %s: %s", chat_id, error)
            return False
        title = validate_title_output((result or {}).get("text"))
        if not title:
            log.warning("chat title generation returned no usable title for %s", chat_id)
            return False
        with self.ctx.session() as session:
            chat = session.get(tm.TeamChat, chat_id)
            if chat is None or chat.title != expected_title:
                return False
            chat.title = title  # 起名不刷新排序时间（照 Solo 的 bumpUpdatedAt: false）
            _publish_chat(session, chat, "chat:session_updated")
        return True

    def generate_title_async(self, chat_id: str, employee_id: str, engine: str, expected_title: str,
                             text: str, locale: str) -> threading.Thread:
        thread = threading.Thread(target=self.generate_title,
                                  args=(chat_id, employee_id, engine, expected_title, text, locale),
                                  name="team-chat-title", daemon=True)
        thread.start()
        return thread

    def regenerate_title(self, chat_id: str, locale: str) -> dict[str, Any]:
        """重命名框 Magic 按钮：按对话开场 + 最近几轮消息重起一个标题（与 Solo regenerate 同一口径）。只返回、不落库。

        返回 ``{"title", "reason"}``：拿到标题时 reason 为 None；否则 title 为 None，reason 是
        ``no_messages`` / ``no_home_node`` / ``model_failed``。
        """
        with self.ctx.session() as session:
            chat = session.get(tm.TeamChat, chat_id)
            employee = session.get(tm.TeamEmployee, chat.employee_id) if chat else None
            if chat is None or employee is None:
                log.warning("chat title regenerate skipped for %s: chat or employee missing", chat_id)
                return {"title": None, "reason": "no_home_node"}
            rows = list(session.scalars(
                select(tm.TeamChatMessage)
                .where(tm.TeamChatMessage.chat_id == chat_id, tm.TeamChatMessage.role.in_(("user", "assistant")))
                .order_by(tm.TeamChatMessage.created_at.desc(), tm.TeamChatMessage.id.desc()).limit(REGENERATE_WINDOW)))
            opening_row = session.scalar(
                select(tm.TeamChatMessage)
                .where(tm.TeamChatMessage.chat_id == chat_id, tm.TeamChatMessage.role == "user")
                .order_by(tm.TeamChatMessage.created_at, tm.TeamChatMessage.id).limit(1))
            lines = []
            for m in reversed(rows):
                content = plain_mentions(m.content or "").strip()
                if not content:
                    continue
                slice_ = REGENERATE_USER_SLICE if m.role == "user" else REGENERATE_ASSISTANT_SLICE
                lines.append(f"{'User' if m.role == 'user' else 'Assistant'}: {content[:slice_]}")
            # 最近窗口没覆盖到会话开头时，开场单独给出（和 Solo 一样），让标题锚定会话主题
            opening = None
            if opening_row is not None and opening_row.id not in {m.id for m in rows}:
                opening = plain_mentions(opening_row.content or "").strip()[:REGENERATE_OPENING_SLICE] or None
            user_id, engine = employee.user_id, employee.engine
        if not lines:
            log.info("chat title regenerate skipped for %s: no messages yet", chat_id)
            return {"title": None, "reason": "no_messages"}
        assignment = self.ctx.store.get_user_assignment(user_id)
        if assignment is None:
            log.warning("chat title regenerate skipped for %s: employee has no home execution node", chat_id)
            return {"title": None, "reason": "no_home_node"}
        try:
            result = self.ctx.node_call(str(assignment["node_id"]), "team_oneshot",
                                        {"engine": engine,
                                         "prompt": build_regenerate_title_prompt(opening, "\n".join(lines), locale),
                                         "user_id": user_id}, timeout=60)
        except Exception as error:  # noqa: BLE001 - Magic 失败就让用户手填，原因写日志
            log.warning("chat title regenerate failed for %s: %s", chat_id, error)
            return {"title": None, "reason": "model_failed"}
        title = validate_title_output((result or {}).get("text"))
        if not title:
            log.warning("chat title regenerate returned no usable title for %s", chat_id)
            return {"title": None, "reason": "model_failed"}
        return {"title": title, "reason": None}

    # ---------------- 下一句预测 ----------------

    def generate_quick_actions(self, message_id: str, *, manual: bool = False) -> bool:
        """给一条回复预测用户的下一句（Multica GenerateChatQuickActionsForTask 的流程）。成败都推 ``chat:quick_actions``；
        ``manual``（用户点了重新生成）时没生成出来带 ``failed``，桌面据此提示。"""
        with self.ctx.session() as session:
            target = session.get(tm.TeamChatMessage, message_id)
            chat = session.get(tm.TeamChat, target.chat_id) if target else None
            if target is None or chat is None:
                return False
            employee_id = chat.employee_id
            employee = session.get(tm.TeamEmployee, employee_id)
            prompt = None
            if _is_plain_reply(target) and employee is not None:
                older = list(session.scalars(select(tm.TeamChatMessage).where(
                    tm.TeamChatMessage.chat_id == chat.id,
                    (tm.TeamChatMessage.created_at < target.created_at)
                    | ((tm.TeamChatMessage.created_at == target.created_at) & (tm.TeamChatMessage.id < target.id)))
                    .order_by(tm.TeamChatMessage.created_at.desc(), tm.TeamChatMessage.id.desc())
                    .limit(QA_CONTEXT_MESSAGES * 2)))
                msgs = [m for m in reversed(older) if not m.failure_reason and (m.content or "").strip()
                        and m.content != STOPPED][-(QA_CONTEXT_MESSAGES - 1):] + [target]
                previous: list[str] = []
                for m in reversed(msgs):
                    for action in m.quick_actions_json or []:
                        label = str(action.get("label") or "").strip()
                        if label and label.lower() not in {p.lower() for p in previous}:
                            previous.append(label)
                prompt = QUICK_ACTIONS_PROMPT + "\n\n" + render_quick_actions_context(msgs, previous[:QA_PREVIOUS_MAX])
            engine = employee.engine if employee else ""
        actions: list[dict[str, Any]] = []
        assignment = self.ctx.store.get_user_assignment(employee_id) if prompt else None
        if prompt and assignment is not None:
            try:
                result = self.ctx.node_call(str(assignment["node_id"]), "team_oneshot",
                                            {"engine": engine, "prompt": prompt, "user_id": employee_id},
                                            timeout=QA_TIMEOUT)
                actions = parse_quick_actions(str((result or {}).get("text") or ""))
            except Exception as error:  # noqa: BLE001 - 建议是锦上添花，失败只收起占位
                log.info("chat quick actions failed for %s: %s", message_id, error)
        with self.ctx.session() as session:
            target = session.get(tm.TeamChatMessage, message_id)
            chat = session.get(tm.TeamChat, target.chat_id) if target else None
            if target is None or chat is None:
                return False
            if actions:
                target.quick_actions_json = actions
            _publish_chat(session, chat, "chat:quick_actions", {
                "chat_id": chat.id, "run_id": target.run_id, "message_id": target.id,
                "quick_actions": target.quick_actions_json or [], "failed": manual and not actions})
        return bool(actions)

    def regenerate_quick_actions(self, session: Session, chat: tm.TeamChat, user_id: str, message_id: Any) -> None:
        """手动重新生成前的校验（Multica RegenerateChatQuickActions）：和发消息同一道调用权限，只对最新一条正常回复，
        这段对话没有在跑 / 排队的运行（新回复马上会替换它）。真正生成由调用方在提交后起后台线程。"""
        require_chat_writable(session, chat, user_id)
        target = session.get(tm.TeamChatMessage, str(message_id or ""))
        if target is None or target.chat_id != chat.id:
            raise TeamNotFound("message not found", "team_chat_message_not_found")
        latest = session.scalars(select(tm.TeamChatMessage).where(
            tm.TeamChatMessage.chat_id == chat.id, tm.TeamChatMessage.role == "assistant")
            .order_by(tm.TeamChatMessage.created_at.desc(), tm.TeamChatMessage.id.desc())).first()
        if latest is None or latest.id != target.id or not _is_plain_reply(target):
            raise TeamConflict("a newer reply arrived, refresh that one instead", "team_chat_quick_actions_stale")
        if chat_runs(session, chat.id, PENDING + ACTIVE):
            raise TeamConflict("still working, try again in a moment", "team_chat_quick_actions_busy")

    def generate_quick_actions_async(self, chat_id: str, message_id: str, *, manual: bool = False) -> bool:
        """后台生成；同一对话已有一次在跑、或全进程并发已满就不起（并收起占位）。"""
        with self._qa_lock:
            admitted = chat_id not in self._qa_chats and len(self._qa_chats) < QA_MAX_CONCURRENT
            if admitted:
                self._qa_chats.add(chat_id)
        if not admitted:
            log.info("chat quick actions skipped for %s: already running or at capacity", chat_id)
            return False

        def run() -> None:
            try:
                self.generate_quick_actions(message_id, manual=manual)
            except Exception:  # noqa: BLE001
                log.exception("chat quick actions crashed for %s", message_id)
            finally:
                with self._qa_lock:
                    self._qa_chats.discard(chat_id)

        threading.Thread(target=run, name="team-chat-quick-actions", daemon=True).start()
        return True

    # ---------------- 运行结束 → 回复 ----------------

    def on_run_status_changed(self, session: Session, run: tm.TeamRun, prev_status: str | None, **_: Any) -> None:
        if not run.chat_id:
            return
        chat = session.get(tm.TeamChat, run.chat_id)
        if chat is None:
            return
        if (run.context_json or {}).get("chat_control_retired"):
            return
        from awb_cp.team.chat_native import run_generation
        if run_generation(run) and run_generation(run) != chat.generation:
            return
        if prev_status is None:
            if run.retry_of_run_id:  # 自动重试：这一轮的输入挪给重试那次（每轮说明读自己那几条用户消息）
                for msg in _user_messages_of(session, run.retry_of_run_id):
                    msg.run_id = run.id
                    guidance = session.get(tm.TeamChatGuidance, msg.id, with_for_update=True)
                    if guidance is not None and guidance.status in OPEN_GUIDANCE:
                        guidance.status, guidance.updated_at = "retry_input", iso()
            return
        if run.status not in TERMINAL or prev_status in TERMINAL:
            return
        wake_job(session, "chat-guidance")
        for interaction in session.scalars(select(tm.TeamChatInteraction).where(
                tm.TeamChatInteraction.run_id == run.id, tm.TeamChatInteraction.status == "pending")):
            interaction.status = "replied"
            from awb_cp.team.chat_native import interaction_view
            _publish_chat(session, chat, "chat:interaction", interaction_view(interaction))
        if run.status == "failed" and will_retry(session, run):
            return  # 失败不是最终结果，等重试那次的结局
        if run.session_id:
            chat.session_id = run.session_id
        if run.work_dir:
            chat.work_dir = run.work_dir
        restored: list[dict[str, Any]] = []
        reply: tm.TeamChatMessage | None = None
        elapsed = self._elapsed_ms(run)
        if run.status == "completed" and (run.context_json or {}).get("silent_chat_wakeup") and not (run.result_output or "").strip():
            pass
        elif run.status == "completed":
            reply = tm.TeamChatMessage(id=new_id("tcmsg"), chat_id=chat.id, role="assistant",
                                       content=run.result_output or "", run_id=run.id, elapsed_ms=elapsed,
                                       created_at=iso())
        elif run.status == "failed":
            reply = tm.TeamChatMessage(id=new_id("tcmsg"), chat_id=chat.id, role="assistant",
                                       content=run.error or "", run_id=run.id,
                                       failure_reason=(run.failure_reason or "agent_error.unknown")[:64],
                                       elapsed_ms=elapsed, created_at=iso())
        elif self._restorable(session, run, chat):
            # 发起人停掉一轮还没产出内容的：输入还给输入框（Multica draft restore），附件一起还
            for msg in _user_messages_of(session, run.id):
                guidance = session.get(tm.TeamChatGuidance, msg.id)
                if guidance is not None and guidance.run_id == run.id:
                    continue
                attachments = [attachment_view(att) for att in session.scalars(
                    select(tm.TeamAttachment).where(tm.TeamAttachment.chat_message_id == msg.id)
                    .order_by(tm.TeamAttachment.created_at))]
                row = tm.TeamChatDraftRestore(id=new_id("tcdr"), chat_id=chat.id, run_id=run.id,
                                              content=msg.content, attachments_json=attachments or None,
                                              created_at=iso())
                session.add(row)
                restored.append({"id": row.id, "message_id": msg.id, "content": msg.content,
                                 "attachments": attachments})
                for att in session.scalars(select(tm.TeamAttachment).where(tm.TeamAttachment.chat_message_id == msg.id)):
                    session.delete(att)
                if guidance is not None:
                    session.delete(guidance)
                session.delete(msg)
        else:
            reply = tm.TeamChatMessage(id=new_id("tcmsg"), chat_id=chat.id, role="assistant", content=STOPPED,
                                       run_id=run.id, elapsed_ms=elapsed, created_at=iso())
        view = None
        if reply is not None:
            session.add(reply)
            if run.status == "completed":
                self._bind_reply_files(session, chat, run, reply)
            session.flush()
            view = message_views(session, [reply])[0]
            if not view.get("native_output"):
                _publish_chat(session, chat, "chat:message", {"chat_id": chat.id, "message": view})
        _touch(chat)
        # 正常回复配下一句预测：占位先告诉桌面，提交后再在后台生成（生成要读到这条回复）
        from awb_cp.team.prompts import chat_channel

        suggest = _is_plain_reply(reply) and run.status == "completed"
        notification_title = (
            chat.title if suggest and chat.status == "active" and chat_channel(session, chat.id) is None else None
        )
        _publish_chat(session, chat, "chat:done", {"chat_id": chat.id, "run_id": run.id, "status": run.status,
                                                    "message": view, "restored": restored,
                                                    "quick_actions_pending": suggest,
                                                    "notification_title": notification_title})
        _publish_chat(session, chat, "chat:session_updated")
        if suggest:
            chat_id, message_id = chat.id, reply.id
            after_commit(session, lambda: self.generate_quick_actions_async(chat_id, message_id))

    @staticmethod
    def _elapsed_ms(run: tm.TeamRun) -> int | None:
        start, end = parse_iso(run.started_at or run.created_at), parse_iso(run.completed_at or iso())
        return max(0, int((end - start).total_seconds() * 1000)) if start and end else None

    @staticmethod
    def _restorable(session: Session, run: tm.TeamRun, chat: tm.TeamChat) -> bool:
        if run.cancelled_by_type != ACTOR_MEMBER or run.cancelled_by_id != chat.user_id:
            return False
        if not run.started_at:
            return True
        return not session.scalar(select(func.count()).select_from(tm.TeamChatEventBatch)
                                  .where(tm.TeamChatEventBatch.run_id == run.id,
                                         tm.TeamChatEventBatch.visible_output.is_(True)))

    @staticmethod
    def _bind_reply_files(session: Session, chat: tm.TeamChat, run: tm.TeamRun, reply: tm.TeamChatMessage) -> None:
        """对话里 ``attachment_upload`` 上传的文件挂到这条回复上：这次运行传的、还没挂到任何地方的。
        按运行认领，不按「这个员工、这段时间」：员工同时在跑别人的私聊时，那边传的文件不会被这边拿走。"""
        attached = select(tm.TeamAttachment.blob_id)
        blobs = session.scalars(select(tm.TeamBlob).where(
            tm.TeamBlob.space_id == chat.space_id, tm.TeamBlob.run_id == run.id, tm.TeamBlob.id.not_in(attached))
            .order_by(tm.TeamBlob.created_at))
        # 正文已用 ![..](attachment://id) 内联过的图不再挂卡片，同一张图不在正文和卡片里各出现一次
        inlined = set(re.findall(r"!\[[^\]\n]*\]\(attachment://([0-9A-Za-z_-]+)\)", reply.content or ""))
        _bind_attachments(session, chat, reply, [b.id for b in blobs if b.id not in inlined],
                          uploader_type="employee", uploader_id=run.employee_id, run_id=run.id)

    # ---------------- 删除 / 取消排队 ----------------

    def cancel_queued(self, session: Session, chat: tm.TeamChat, user_id: str, run_id: str | None) -> list[dict[str, Any]]:
        runs = self.ctx.services.get("runs")
        pending = chat_runs(session, chat.id, PENDING + ACTIVE)[1:]
        targets = [r for r in pending if r.status in PENDING and (not run_id or r.id == run_id)]
        if run_id and not targets:
            raise TeamConflict("that message is no longer queued", "team_chat_not_queued")
        out = []
        for run in targets:
            msgs = _user_messages_of(session, run.id)
            # 附件跟着一起还（照 Multica：编辑排队消息会把附件放回输入框）
            attachments = [attachment_view(att) for att in session.scalars(
                select(tm.TeamAttachment).where(tm.TeamAttachment.chat_message_id.in_([m.id for m in msgs]))
                .order_by(tm.TeamAttachment.created_at))] if msgs else []
            item = {"run_id": run.id, "message_id": msgs[0].id if msgs else None,
                    "content": "\n\n".join(m.content for m in msgs), "attachments": attachments}
            if runs is not None and runs.cancel(session, run.id, actor_type=ACTOR_MEMBER, actor_id=user_id):
                out.append(item)
                # 内容已随这次响应还给调用方，不再留待恢复的记录
                for row in session.scalars(select(tm.TeamChatDraftRestore).where(tm.TeamChatDraftRestore.run_id == run.id)):
                    session.delete(row)
        return out

    def prioritize_queued(self, session: Session, chat: tm.TeamChat, run_id: str) -> dict[str, Any]:
        """Multica PrioritizeQueuedChatTask：把一条排队的消息提到队首，并告诉调用方现在该停哪一轮
        （调用方再走普通的停止，保留停止的草稿恢复语义）。没有已领出的当前一轮时没东西可替换，409。"""
        rows = chat_runs(session, chat.id, PENDING + ACTIVE)
        active = next((r for r in rows if r.status in ACTIVE), None)
        target = next((r for r in rows if r.id == run_id and r.status == "queued"), None)
        if target is None:
            raise TeamConflict("that message is no longer queued", "team_chat_not_queued")
        if active is None:
            raise TeamConflict("there is no active reply to replace", "team_chat_no_active_run")
        for r in rows:  # 之前被提上来的降一档，保证只有这一条在最前
            if r is not target and r.status == "queued" and r.priority >= STEER_PRIORITY:
                r.priority = STEER_PRIORITY - 1
        target.priority = STEER_PRIORITY
        return {"run_id": target.id, "active_run_id": active.id}

    def delete(self, session: Session, chat: tm.TeamChat, user_id: str) -> None:
        runs = self.ctx.services.get("runs")
        alive = chat_runs(session, chat.id, PENDING + ACTIVE)
        user = chat.user_id
        from awb_cp.team.chat_native import cleanup_chat
        cleanup_chat(self.ctx, session, chat.id)
        session.execute(delete(tm.TeamChatSubmission).where(tm.TeamChatSubmission.chat_id == chat.id))
        session.execute(delete(tm.TeamChatGuidance).where(tm.TeamChatGuidance.chat_id == chat.id))
        session.execute(delete(tm.TeamChatWakeup).where(tm.TeamChatWakeup.chat_id == chat.id))
        message_ids = list(session.scalars(select(tm.TeamChatMessage.id).where(tm.TeamChatMessage.chat_id == chat.id)))
        for row in session.scalars(select(tm.TeamChatDraftRestore).where(tm.TeamChatDraftRestore.chat_id == chat.id)):
            session.delete(row)
        if message_ids:
            for att in session.scalars(select(tm.TeamAttachment).where(tm.TeamAttachment.chat_message_id.in_(message_ids))):
                session.delete(att)
            for msg in session.scalars(select(tm.TeamChatMessage).where(tm.TeamChatMessage.chat_id == chat.id)):
                session.delete(msg)
        chat_id, space_id = chat.id, chat.space_id
        session.delete(chat)
        session.flush()  # 先删对话：取消运行时的回调找不到对话就不再写回复
        for run in alive:
            if runs is not None:
                runs.cancel(session, run.id, actor_type=ACTOR_MEMBER, actor_id=user_id)
        publish(session, "chat:session_deleted", {"chat_id": chat_id}, space_id=space_id, user_id=user,
                actor_type=ACTOR_MEMBER, actor_id=user_id)


# ---------------------------------------------------------------------------
# 常用员工（照 Multica chat_pinned_agent.go）
# ---------------------------------------------------------------------------

MAX_PINNED_EMPLOYEES = 5


def _pinned(session: Session, space_id: str, user_id: str) -> list[tm.TeamChatPinnedEmployee]:
    return list(session.scalars(select(tm.TeamChatPinnedEmployee).where(
        tm.TeamChatPinnedEmployee.space_id == space_id, tm.TeamChatPinnedEmployee.user_id == user_id)
        .order_by(tm.TeamChatPinnedEmployee.position, tm.TeamChatPinnedEmployee.created_at)))


def _pinnable(session: Session, space_id: str, employee_id: str, user_id: str) -> bool:
    """能和它对话的员工才能置顶 / 列出（归档、权限变了的置顶不再出现，照 Multica resolveChatAgentAccess）。"""
    employee = session.get(tm.TeamEmployee, employee_id)
    return (employee is not None and employee.space_id == space_id and not employee.archived_at
            and can_view_employee(session, employee, user_id)
            and can_invoke_employee(session, employee, actor_type=ACTOR_MEMBER, actor_id=user_id))


# ---------------------------------------------------------------------------
# 数字员工工具（契约第 8 节：multica chat history / thread）
# ---------------------------------------------------------------------------


def _current_chat(session: Session, ident: RunIdentity) -> tm.TeamChat:
    if not ident.chat_id:
        raise TeamError("this run is not serving a chat; chat tools only read the conversation you are running for",
                        "NOT_IN_CHAT")
    chat = session.get(tm.TeamChat, ident.chat_id)
    if chat is None:
        raise TeamNotFound("chat not found", "team_chat_not_found")
    return chat


def _channel_binding(session: Session, chat: tm.TeamChat) -> tm.TeamChannelChatBinding | None:
    return session.scalar(select(tm.TeamChannelChatBinding).where(tm.TeamChannelChatBinding.chat_id == chat.id))


def _tool_page(session: Session, chat: tm.TeamChat, args: dict[str, Any]) -> dict[str, Any]:
    limit = args.get("limit") or PAGE_DEFAULT
    if not isinstance(limit, int) or isinstance(limit, bool):
        raise TeamError("limit must be an integer", "INVALID_ARGS")
    # 接着聊天工具会话的对话：上一次 /new、/clear 之前的不给（那是已经清掉的上下文）
    binding = _channel_binding(session, chat)
    page = history_page(session, chat.id, before=args.get("before") or None, limit=limit,
                        since=binding.context_since if binding is not None else None)
    messages = [{k: m[k] for k in ("id", "role", "content", "failure_reason", "created_at")}
                | {"attachments": [{"id": a["id"], "blob_id": a["blob_id"], "filename": a["filename"]}
                                   for a in m["attachments"]]}
                for m in page["messages"]]
    return {"chat_id": chat.id, "title": chat.title, "messages": messages, "has_more": page["has_more"],
            "next_cursor": page["next_cursor"]}


_PAGE_SCHEMA = {
    "limit": {"type": "integer", "description": f"Maximum number of messages (1-{PAGE_MAX}, default {PAGE_DEFAULT})"},
    "before": {"type": "string", "description": "next_cursor from a prior page, to read older messages"},
}


def _live_group_history(session: Session, chat: tm.TeamChat, args: dict[str, Any]) -> dict[str, Any] | None:
    """对话接着的是能实时读的群（泛微 E10、飞书）时，从平台读整个群（multica fork weaver/history.go）；其余为 None。"""
    from awb_cp.team import channel_engine as ce

    binding = _channel_binding(session, chat)
    inst = session.get(tm.TeamChannelInstallation, binding.installation_id) if binding is not None else None
    live = ce.GROUP_HISTORY.get(inst.channel_type) if inst is not None and binding.chat_type == ce.GROUP else None
    if live is None:
        return None
    # 读群要以群里某个人的身份：最近一个在这个群里叫过数字员工的人
    asker = session.scalar(select(tm.TeamChannelRunDelivery.sender_id).where(
        tm.TeamChannelRunDelivery.installation_id == inst.id,
        tm.TeamChannelRunDelivery.external_chat_id == binding.external_chat_id)
        .order_by(tm.TeamChannelRunDelivery.created_at.desc())) or ""
    info = ce.InstallationInfo(id=inst.id, channel_type=inst.channel_type, config=dict(inst.config_json or {}),
                               secrets=dict(inst.secrets_json or {}), updated_at=inst.updated_at)
    try:
        page = live(info, binding.external_chat_id, asker, binding.context_start_message_id,
                    str(args.get("before") or ""), int(args.get("limit") or 0))
    except Exception as error:  # noqa: BLE001 - 平台读不到要让员工知道
        raise TeamError(f"could not read the {inst.channel_type} group: {error}", "team_channel_history_unavailable",
                        status=503) from error
    return {"chat_id": chat.id, "title": chat.title, **page, "has_more": bool(page["next_cursor"])}


def _register_tools(ctx: TeamContext) -> None:
    @ctx.tools.register(
        "chat_history", category="chat",
        description="Messages of the chat conversation you are running for, newest page first in chronological order "
                    "(multica chat history). Reads only the current conversation. When it is a Weaver E10 or Feishu group, "
                    "the group is read live, including messages that did not @ you.",
        input_schema={"type": "object", "properties": dict(_PAGE_SCHEMA)})
    def chat_history(session: Session, _ctx: TeamContext, ident: RunIdentity, args: dict[str, Any]) -> Any:
        chat = _current_chat(session, ident)
        live = _live_group_history(session, chat, args)
        return live if live is not None else _tool_page(session, chat, args)

    @ctx.tools.register(
        "chat_thread", category="chat",
        description="Read one thread of the chat you are running for (multica chat thread). A direct chat has a "
                    "single thread: omit id, or pass the current chat id; any other conversation is refused.",
        input_schema={"type": "object", "properties": {
            "id": {"type": "string", "description": "Thread id; defaults to the current conversation"},
            **_PAGE_SCHEMA}})
    def chat_thread(session: Session, _ctx: TeamContext, ident: RunIdentity, args: dict[str, Any]) -> Any:
        chat = _current_chat(session, ident)
        if args.get("id") and args["id"] != chat.id:
            raise TeamForbidden("you can only read the conversation you are running for", "FORBIDDEN")
        return _tool_page(session, chat, args)


# ---------------------------------------------------------------------------
# 路由
# ---------------------------------------------------------------------------


def register(router: APIRouter, ctx: TeamContext) -> None:
    service = ChatService(ctx)
    ctx.services["chat"] = service
    ctx.bus.on("run.status_changed", service.on_run_status_changed)
    ctx.jobs.add_deadline("chat-guidance", service.settle_guidance, threaded=True)
    _register_tools(ctx)
    current_user = user_dependency(ctx)

    @router.post("/v1/spaces/{space_id}/chats")
    def create_chat(space_id: str, body: dict[str, Any] = Body(default_factory=dict),
                    user: dict = Depends(current_user)) -> Any:
        employee_id = _str(body.get("employee_id"), "employee_id", 64, required=True)
        title = _str(body.get("title"), "title", TITLE_MAX)
        with ctx.session() as session:
            require_member(session, space_id, user["id"])
            employee = session.get(tm.TeamEmployee, employee_id)
            if employee is None or employee.space_id != space_id:
                raise TeamNotFound("digital employee not found", "team_employee_not_found")
            if not can_view_employee(session, employee, user["id"]):
                raise TeamForbidden("you do not have access to this digital employee", "team_employee_access_forbidden")
            if employee.archived_at:
                raise TeamError("this digital employee is archived", "team_chat_employee_archived")
            if not can_invoke_employee(session, employee, actor_type=ACTOR_MEMBER, actor_id=user["id"]):
                raise TeamForbidden("you cannot invoke this digital employee", "invocation_not_allowed")
            now = iso()
            chat = tm.TeamChat(id=new_id("tch"), space_id=space_id, employee_id=employee.user_id, user_id=user["id"],
                               title=title, project_id=_project_id(session, space_id, body.get("project_id"), user["id"], employee.user_id),
                               status="active", created_at=now, updated_at=now)
            session.add(chat)
            session.flush()
            _publish_chat(session, chat, "chat:session_created")
            return ok(chat_view(session, chat))

    @router.get("/v1/spaces/{space_id}/chats")
    def list_chats(space_id: str, status: str = Query(default=""), user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            require_member(session, space_id, user["id"])
            q = select(tm.TeamChat).where(tm.TeamChat.space_id == space_id, tm.TeamChat.user_id == user["id"])
            if status == "archived":
                q = q.where(tm.TeamChat.status == "archived")
            elif status != "all":
                q = q.where(tm.TeamChat.status == "active")
            chats = list(session.scalars(q.order_by(tm.TeamChat.updated_at.desc())))
            employees = _employee_map(session, chats)
            _members = _chat_members(session, chats, employees)
            visible_employees = {employee_id for employee_id, employee in employees.items()
                                 if can_view_employee(session, employee, user["id"])}
            visible = [chat for chat in chats if chat.employee_id in visible_employees]
            return ok(chat_views(session, visible, employees=employees))

    @router.get("/v1/spaces/{space_id}/chats/pending")
    def list_pending(space_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            require_member(session, space_id, user["id"])
            rows = list(session.execute(
                select(tm.TeamRun.id, tm.TeamRun.status, tm.TeamRun.chat_id)
                .join(tm.TeamChat, tm.TeamChat.id == tm.TeamRun.chat_id)
                .where(tm.TeamChat.space_id == space_id, tm.TeamChat.user_id == user["id"],
                       tm.TeamRun.status.in_(PENDING + ACTIVE))
                .order_by(tm.TeamRun.created_at)))
            # awaiting：这一轮还有交互等用户回答（ask-user / 审批 / 计划审阅），照 Solo 的「等你处理」
            waiting = set(session.scalars(select(tm.TeamChatInteraction.run_id).where(
                tm.TeamChatInteraction.run_id.in_([r.id for r in rows]),
                tm.TeamChatInteraction.status == "pending")))
            return ok([{"run_id": r.id, "status": r.status, "chat_id": r.chat_id, "awaiting": r.id in waiting}
                       for r in rows])

    @router.get("/v1/spaces/{space_id}/chats/unread-count")
    def unread_count(space_id: str, user: dict = Depends(current_user)) -> Any:
        """侧栏「对话」未读数：我的进行中对话里未读的数字员工回复总数（口径同 chat_view 的 unread_count，照 Multica 按消息数算）。
        ``by_chat`` 让客户端扣掉正在看的那个对话。"""
        with ctx.session() as session:
            require_member(session, space_id, user["id"])
            by_chat = _unread_by_chat(session, user["id"], space_id).get(space_id, {})
            return ok({"count": sum(by_chat.values()), "by_chat": by_chat})

    @router.get("/v1/chats/unread-summary")
    def unread_chat_summary(user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            return ok({sid: sum(counts.values()) for sid, counts in _unread_by_chat(session, user["id"]).items()})

    @router.get("/v1/chats/{chat_id}")
    def get_chat(chat_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            return ok(chat_view(session, own_chat(session, chat_id, user["id"])))

    @router.post("/v1/spaces/{space_id}/chats/read-all")
    def mark_all_read(space_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            user_id = user["id"]
            require_member(session, space_id, user_id)
            now = iso()
            unread = select(tm.TeamChatMessage.id).where(
                tm.TeamChatMessage.chat_id == tm.TeamChat.id, tm.TeamChatMessage.role == "assistant",
                tm.TeamChatMessage.created_at <= now,
                or_(tm.TeamChat.last_read_at.is_(None), tm.TeamChatMessage.created_at > tm.TeamChat.last_read_at),
            ).exists()
            chats = list(session.scalars(select(tm.TeamChat).where(
                tm.TeamChat.space_id == space_id, tm.TeamChat.user_id == user_id,
                tm.TeamChat.status == "active", unread,
            )))
            employees = _employee_map(session, chats)
            _members = _chat_members(session, chats, employees)
            marked = [chat.id for chat in chats if (employee := employees.get(chat.employee_id)) is not None
                      and can_view_employee(session, employee, user_id)]
            if marked:
                session.execute(update(tm.TeamChat).where(
                    tm.TeamChat.id.in_(marked),
                    or_(tm.TeamChat.last_read_at.is_(None), tm.TeamChat.last_read_at < now),
                ).values(last_read_at=now))
                publish(session, "chat:read_all", {"space_id": space_id, "chat_ids": marked, "read_at": now},
                        space_id=space_id, user_id=user_id, actor_type=ACTOR_MEMBER, actor_id=user_id)
            return ok({"chat_ids": marked, "read_at": now})

    @router.patch("/v1/chats/{chat_id}")
    def update_chat(chat_id: str, body: dict[str, Any] = Body(default_factory=dict),
                    user: dict = Depends(current_user)) -> Any:
        if ("title" in body) == ("project_id" in body):
            raise TeamError("exactly one of title or project_id is required", "team_invalid")
        with ctx.session() as session:
            chat = own_chat(session, chat_id, user["id"], for_update=True)
            # 改标题只改设置，不刷新排序时间（照 Solo：title 属于只改设置的字段，改名不把对话顶到最上面）；
            # 移到别的项目算活动，照常刷新。
            if "title" in body:
                chat.title = _str(body["title"], "title", TITLE_MAX, required=True)
            else:
                project_id = _project_id(session, chat.space_id, body["project_id"], user["id"], chat.employee_id)
                if chat.project_id != project_id:
                    chat.revision += 1
                    if chat.resume_anchor_json:
                        chat.resume_anchor_json = {key: value for key, value in chat.resume_anchor_json.items()
                                                   if key != "workspace_spec"}
                chat.project_id = project_id
                _touch(chat)
            _publish_chat(session, chat, "chat:session_updated")
            return ok(chat_view(session, chat))

    @router.patch("/v1/chats/{chat_id}/pin")
    def pin_chat(chat_id: str, body: dict[str, Any] = Body(default_factory=dict),
                 user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            chat = own_chat(session, chat_id, user["id"])
            chat.pinned_at = (chat.pinned_at or iso()) if body.get("pinned") else None
            _publish_chat(session, chat, "chat:session_updated")
            return ok(chat_view(session, chat))

    @router.patch("/v1/chats/{chat_id}/archive")
    def archive_chat(chat_id: str, body: dict[str, Any] = Body(default_factory=dict),
                     user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            chat = own_chat(session, chat_id, user["id"], for_update=True)
            chat.status = "archived" if body.get("archived") else "active"
            if chat.status == "archived":
                wakeups = ctx.services.get("chat_wakeups")
                if wakeups is not None:
                    wakeups.archive(session, chat)
            _touch(chat)
            _publish_chat(session, chat, "chat:session_updated")
            return ok(chat_view(session, chat))

    @router.delete("/v1/chats/{chat_id}")
    def delete_chat(chat_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            chat = session.get(tm.TeamChat, chat_id, with_for_update=True)
            if chat is None:
                raise TeamNotFound("chat not found", "team_chat_not_found")
            require_member(session, chat.space_id, user["id"])  # 失去员工权限也能删自己的对话
            if chat.user_id != user["id"]:
                raise TeamForbidden("not your chat", "team_chat_forbidden")
            service.delete(session, chat, user["id"])
            return ok({"deleted": chat_id})

    @router.post("/v1/chats/{chat_id}/messages")
    def send_message(chat_id: str, body: dict[str, Any] = Body(default_factory=dict),
                     user: dict = Depends(current_user)) -> Any:
        request_id = _str(body["request_id"], "request_id", 64, required=True) if body.get("request_id") is not None else None
        content = _str(body.get("content"), "content", MAX_CONTENT, trim=request_id is None)
        attachment_ids = body.get("attachment_ids")
        if attachment_ids is None:
            attachment_ids = []
        if not isinstance(attachment_ids, list) or any(
                not isinstance(blob_id, str) or not blob_id or len(blob_id) > 64 for blob_id in attachment_ids):
            raise TeamError("attachment_ids must be an array of blob ids", "team_invalid")
        steer = body.get("steer", False)
        if not isinstance(steer, bool):
            raise TeamError("steer must be a boolean", "team_invalid")
        locale = title_locale(body)
        with ctx.session() as session:
            chat = own_chat(session, chat_id, user["id"], for_update=True)
            result = service.submit(session, chat, user["id"], content, attachment_ids, request_id, steer=steer)
        seed = result.pop("title_seed")
        if seed:
            title, employee_id, engine, text = seed
            service.generate_title_async(chat_id, employee_id, engine, title, plain_mentions(text), locale)
        return ok(result)

    @router.get("/v1/chats/{chat_id}/messages")
    def list_messages(chat_id: str, before: str = Query(default=""), limit: int = Query(default=PAGE_DEFAULT),
                      user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            own_chat(session, chat_id, user["id"])
            return ok(history_page(session, chat_id, before=before or None, limit=limit))

    @router.post("/v1/chats/{chat_id}/read")
    def mark_read(chat_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            chat = own_chat(session, chat_id, user["id"])
            chat.last_read_at = iso()
            _publish_chat(session, chat, "chat:session_updated")
            return ok(chat_view(session, chat))

    @router.post("/v1/chats/{chat_id}/messages/{message_id}/dismiss-failure")
    def dismiss_failure(chat_id: str, message_id: str, user: dict = Depends(current_user)) -> Any:
        """忽略一条失败回复：失败卡片与列表的失败态熄灭，消息保留。只对失败回复生效，重复忽略幂等。
        这里不动已读状态；未读红点由打开对话时的标已读清掉（忽略只能在打开的对话里点，所以一般已读过了）。"""
        with ctx.session() as session:
            chat = own_chat(session, chat_id, user["id"])
            message = session.get(tm.TeamChatMessage, message_id)
            if message is None or message.chat_id != chat.id:
                raise TeamNotFound("message not found", "team_chat_message_not_found")
            if not message.failure_reason:
                raise TeamError("only a failed reply can be dismissed", "team_chat_not_failed")
            if message.failure_dismissed_at is None:
                message.failure_dismissed_at = iso()
                _publish_chat(session, chat, "chat:session_updated")
            return ok(chat_view(session, chat))

    @router.post("/v1/chats/{chat_id}/title/regenerate")
    def regenerate_title(chat_id: str, body: dict[str, Any] = Body(default_factory=dict),
                         user: dict = Depends(current_user)) -> Any:
        locale = title_locale(body)
        with ctx.session() as session:
            own_chat(session, chat_id, user["id"])
        return ok(service.regenerate_title(chat_id, locale))

    @router.post("/v1/chats/{chat_id}/quick-actions/regenerate")
    def regenerate_quick_actions(chat_id: str, body: dict[str, Any] = Body(default_factory=dict),
                                 user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            chat = own_chat(session, chat_id, user["id"])
            service.regenerate_quick_actions(session, chat, user["id"], body.get("message_id"))
        if not service.generate_quick_actions_async(chat_id, str(body["message_id"]), manual=True):
            raise TeamConflict("suggestions are already being generated", "team_chat_quick_actions_busy")
        return ok({"message_id": body["message_id"]})

    @router.get("/v1/spaces/{space_id}/chat-pinned-employees")
    def list_pinned_employees(space_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            require_member(session, space_id, user["id"])
            return ok([{"employee_id": p.employee_id, "position": p.position}
                       for p in _pinned(session, space_id, user["id"]) if _pinnable(session, space_id, p.employee_id,
                                                                                    user["id"])])

    @router.post("/v1/spaces/{space_id}/chat-pinned-employees")
    def pin_employee(space_id: str, body: dict[str, Any] = Body(default_factory=dict),
                     user: dict = Depends(current_user)) -> Any:
        employee_id = _str(body.get("employee_id"), "employee_id", 64, required=True)
        with ctx.session() as session:
            require_member(session, space_id, user["id"])
            if not _pinnable(session, space_id, employee_id, user["id"]):
                raise TeamNotFound("digital employee not found", "team_employee_not_found")
            existing = _pinned(session, space_id, user["id"])
            # 归档 / 权限变了的置顶行列表里已经看不见了，却还占着上限：用户会卡在
            # 「已达上限」且没有任何可取消的行。这里顺手清掉，上限只按可见行算。
            visible = []
            for pinned in existing:
                if _pinnable(session, space_id, pinned.employee_id, user["id"]):
                    visible.append(pinned)
                else:
                    session.delete(pinned)
            row = next((p for p in visible if p.employee_id == employee_id), None)
            if row is None:
                if len(visible) >= MAX_PINNED_EMPLOYEES:
                    raise TeamError("pinned employee limit reached", "team_chat_pin_limit")
                row = tm.TeamChatPinnedEmployee(space_id=space_id, user_id=user["id"], employee_id=employee_id,
                                                position=max((p.position for p in visible), default=0) + 1,
                                                created_at=iso())
                if not insert_if_absent(session, row):  # 并发的另一次刚置顶过：当作已置顶
                    # 加锁读才能看到对方刚提交的行（MySQL 可重复读下普通读还是旧快照）
                    row = session.get(tm.TeamChatPinnedEmployee, (space_id, user["id"], employee_id),
                                      with_for_update=True, populate_existing=True) or row
            return ok({"employee_id": row.employee_id, "position": row.position})

    @router.delete("/v1/spaces/{space_id}/chat-pinned-employees/{employee_id}")
    def unpin_employee(space_id: str, employee_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            require_member(session, space_id, user["id"])
            row = session.get(tm.TeamChatPinnedEmployee, (space_id, user["id"], employee_id))
            if row is not None:
                session.delete(row)
            return ok({"employee_id": employee_id})

    @router.get("/v1/chats/{chat_id}/pending")
    def get_pending(chat_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            return ok(pending_view(session, own_chat(session, chat_id, user["id"])))

    @router.get("/v1/chats/{chat_id}/draft-restores")
    def list_draft_restores(chat_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            own_chat(session, chat_id, user["id"])
            rows = list(session.scalars(select(tm.TeamChatDraftRestore).where(tm.TeamChatDraftRestore.chat_id == chat_id)
                                        .order_by(tm.TeamChatDraftRestore.created_at, tm.TeamChatDraftRestore.id)))
            now = parse_iso(iso())
            fresh = []
            for row in rows:  # 超过一天没人认领的丢掉，免得隔很久突然冒出一句
                made = parse_iso(row.created_at)
                if made and now and (now - made).total_seconds() > DRAFT_RESTORE_TTL_S:
                    session.delete(row)
                else:
                    fresh.append({"id": row.id, "run_id": row.run_id, "content": row.content,
                                  "attachments": row.attachments_json or [], "created_at": row.created_at})
            return ok({"restores": fresh})

    @router.delete("/v1/chats/{chat_id}/draft-restores/{restore_id}")
    def consume_draft_restore(chat_id: str, restore_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            own_chat(session, chat_id, user["id"])
            row = session.get(tm.TeamChatDraftRestore, restore_id)
            if row is not None and row.chat_id == chat_id:
                session.delete(row)
            return ok({"id": restore_id})

    @router.post("/v1/chats/{chat_id}/queued/{run_id}/prioritize")
    def prioritize_queued(chat_id: str, run_id: str, user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            chat = own_chat(session, chat_id, user["id"])
            return ok(service.prioritize_queued(session, chat, run_id))

    @router.delete("/v1/chats/{chat_id}/queued")
    def clear_queued(chat_id: str, run_id: str = Query(default=""), user: dict = Depends(current_user)) -> Any:
        with ctx.session() as session:
            chat = own_chat(session, chat_id, user["id"])
            return ok({"cancelled": service.cancel_queued(session, chat, user["id"], run_id or None)})
