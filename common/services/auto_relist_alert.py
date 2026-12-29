"""续售终止后，通过卖家账号绑定的自动发货邮件渠道提醒。"""
from __future__ import annotations

from loguru import logger
from sqlalchemy import select

from common.db.query_conditions import not_deleted
from common.db.session import async_session_maker
from common.models.auto_relist_event import AutoRelistEvent
from common.models.message_notification import MessageNotification
from common.models.notification_channel import NotificationChannel
from common.models.xy_account import XYAccount
from common.services.email_log_service import EMAIL_OPERATION_RELIST_FAILURE
from common.services.notification_types import resolve_stored_notification_types
from common.utils.notification_config import parse_notification_config
from common.utils.notification_utils import send_email_notification


def _subscribed(value: object) -> bool:
    types, invalid = resolve_stored_notification_types(value)
    return not invalid and "delivery" in types


async def _email_routes(event: AutoRelistEvent) -> list[dict]:
    binding, channel = MessageNotification, NotificationChannel
    stmt = (
        select(binding.notify_types, channel.config_payload)
        .select_from(binding)
        .join(channel, channel.id == binding.channel_id)
        .join(XYAccount, XYAccount.id == binding.account_pk)
        .where(
            binding.owner_id == event.user_id,
            channel.owner_id == event.user_id,
            XYAccount.owner_id == event.user_id,
            binding.account_identifier == event.account_id,
            XYAccount.account_id == event.account_id,
            binding.enabled.is_(True), not_deleted(binding),
            channel.enabled.is_(True), not_deleted(channel),
            channel.channel_type == "email",
        )
        .order_by(channel.id)
    )
    async with async_session_maker() as session:
        rows = (await session.execute(stmt)).all()
    routes = {}
    for subscription, payload in rows:
        try:
            config = parse_notification_config(payload)
        except ValueError:
            continue
        recipient = str(config.get("recipient_email") or "").strip().casefold()
        if recipient and _subscribed(subscription) and _subscribed(config.get("notify_types")):
            routes.setdefault(recipient, config)
    return list(routes.values())


async def notify_relist_failure(event: AutoRelistEvent) -> None:
    """仅由成功提交终态的 worker 调用。邮件故障不得触发重新发布。"""
    actions = {
        "failed": "尝试次数已达上限，已停止重试。排除问题后重新保存并启用规则。",
        "unknown": "平台发布结果未知，已停止重发。请先核对在售商品，再进行人工对账。",
        "paused": "续售已暂停，请检查素材、账号状态和卡券关联。",
    }
    if event.status not in actions:
        return
    # 平台原始报错可能包含签名链接、令牌等，仅在有权限的管理页面展示。
    message = (
        f"闲鱼自动续售需要处理\n{actions[event.status]}\n"
        f"素材 ID：{event.material_id}，原商品 ID：{event.old_item_id}\n"
        f"订单尾号：{event.order_no[-4:]}，尝试次数：{event.attempt_count}\n"
        f"请在「商品发布 → 素材库 → 自动续售 → 最近执行记录」查看原因（事件 {event.id}）。"
    )
    try:
        routes = await _email_routes(event)
    except Exception as exc:
        logger.error("[自动续售] 查询邮件渠道失败 event_id={} {}", event.id, type(exc).__name__)
        return
    if not routes:
        logger.warning("[自动续售] 无可用的自动发货邮件订阅 event_id={}", event.id)
    for config in routes:
        try:
            sent = await send_email_notification(
                config, message, owner_id=event.user_id,
                trigger_operation=EMAIL_OPERATION_RELIST_FAILURE,
                subject="闲鱼自动续售需要处理",
            )
        except Exception:
            sent = False
        if not sent:
            logger.error("[自动续售] 邮件提醒失败 event_id={}", event.id)
