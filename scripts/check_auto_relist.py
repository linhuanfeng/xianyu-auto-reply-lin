"""在仓库根目录运行 python -m scripts.check_auto_relist，仅使用内存数据库和模拟邮件。"""
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from common.models.auto_relist_event import AutoRelistEvent
from common.models.auto_relist_rule import AutoRelistRule
from common.services import auto_relist_alert as alert
from common.services.auto_relist_task import AutoRelistTask
from common.utils.time_utils import get_beijing_now_naive


class RelistTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        for model in (AutoRelistRule, AutoRelistEvent):
            model.__table__.create(engine)
        db = self.db = Session(engine, expire_on_commit=False)
        self.addCleanup(db.close)
        self.session = SimpleNamespace(**{
            name: AsyncMock(side_effect=getattr(db, name))
            for name in ("execute", "commit", "rollback", "refresh")
        })
        self.task = AutoRelistTask(max_retries=3)
        shared = dict(user_id=1, account_id="a", material_id=2)
        self.rule = AutoRelistRule(id=3, current_item_id="old", card_id=4, enabled=True, **shared)
        self.event = AutoRelistEvent(id=5, rule_id=3, old_item_id="old", order_no="0123456789",
                                     status="checking", claim_token="test", attempt_count=1, **shared)
        db.add_all([self.rule, self.event])
        db.commit()
        self.mail = AsyncMock(return_value=True)
        self.routes = AsyncMock(return_value=[{}])
        for name, mock in [("send_email_notification", self.mail), ("_email_routes", self.routes)]:
            replacement = patch.object(alert, name, mock)
            replacement.start()
            self.addCleanup(replacement.stop)

    async def test_rejections_and_terminal_alert(self):
        event = self.event
        for attempt, delay in enumerate((60, 300, None), 1):
            event.status, event.publish_state = "publishing", "submitted"
            event.claim_token, event.attempt_count = str(attempt), attempt
            self.db.commit()
            await self.task._schedule_retry(self.session, event, self.rule, "private-details", rejected=True)
            self.db.refresh(event)
            self.assertEqual(self.rule.retry_count, attempt)
            if delay:
                self.assertEqual(event.status, "retry")
                self.assertAlmostEqual((event.next_retry_at - get_beijing_now_naive()).total_seconds(), delay, delta=2)
                self.mail.assert_not_awaited()
        self.assertEqual((event.status, event.next_retry_at, self.rule.status), ("failed", None, "error"))
        self.assertNotIn("private-details", self.mail.await_args.args[1])
        await self.task._schedule_retry(self.session, event, self.rule, "duplicate", rejected=True)
        self.mail.assert_awaited_once()

    async def test_mail_error_does_not_republish(self):
        self.event.attempt_count = 3
        self.mail.side_effect = TimeoutError
        await self.task._schedule_retry(self.session, self.event, self.rule, "sync failed")
        self.mail.assert_awaited_once()
        self.assertEqual(self.event.status, "failed")
        self.assertIsNone(self.event.next_retry_at)

    async def test_submitted_cannot_be_blindly_retried(self):
        self.event.status, self.event.publish_state = "publishing", "submitted"
        self.db.commit()
        await self.task._schedule_retry(self.session, self.event, self.rule, "lost response")
        self.assertEqual(self.event.status, "publishing")
        await self.task._recover_one_expired_event(self.session, self.event, get_beijing_now_naive())
        self.assertEqual(self.event.status, "unknown")
        self.assertIsNone(self.event.next_retry_at)

    async def test_binding_filters(self):
        for sql in (
            "create table xy_accounts(id, owner_id, account_id)",
            "insert into xy_accounts values (10,1,'a')",
            "create table xy_message_notifications(account_pk,owner_id,account_identifier,channel_id,enabled,is_deleted,notify_types)",
            "create table xy_notification_channels(id,owner_id,channel_type,enabled,is_deleted,config JSON)",
        ):
            self.db.execute(text(sql))
        import json
        for index, (owner, sub, types, recipient) in enumerate([
            (1, "delivery", ["delivery"], "a"), (1, "delivery", ["delivery"], "A"),
            (2, "delivery", ["delivery"], "b"), (1, "chat", ["delivery"], "c"),
            (1, "delivery", ["account"], "d"),
        ]):
            self.db.execute(text("insert into xy_message_notifications values (10,1,'a',:id,1,0,:sub)"),
                            {"id": index, "sub": sub})
            self.db.execute(text("insert into xy_notification_channels values (:id,:owner,'email',1,0,:cfg)"),
                            {"id": index, "owner": owner, "cfg": json.dumps({"recipient_email":recipient, "notify_types":types})})
        with patch.object(alert, "async_session_maker") as maker:
            maker.return_value.__aenter__.return_value = self.session
            routes = await original_routes(self.event)
            self.assertEqual([x["recipient_email"] for x in routes], ["a"])


original_routes = alert._email_routes
if __name__ == "__main__":
    unittest.main()
