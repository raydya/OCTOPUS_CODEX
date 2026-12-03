from __future__ import annotations

import asyncio
import json
from pathlib import Path
import sys
import unittest

from octopus.agy import AgyClient, _topic_result

PROJECT_ROOT = Path(__file__).resolve().parents[1]
FAKE_AGY = Path(__file__).parent / "fixtures" / "fake_agy.py"


class TopicRoutingAgyTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = AgyClient(
            sys.executable,
            extra_args=[str(FAKE_AGY)],
            request_timeout=10,
        )
        await self.client.start()

    async def asyncTearDown(self):
        await self.client.close()

    def test_topic_result_accepts_raw_and_fenced_json(self):
        sample = {
            "action": "new",
            "topic_id": None,
            "title": "订单超时排查",
            "summary": "排查订单创建超时问题",
            "reason": "independent question",
            "clarification": "",
            "use_pending": False,
            "context_ids": [],
        }
        raw = json.dumps(sample, ensure_ascii=False)
        self.assertEqual(_topic_result(raw), sample)
        self.assertEqual(_topic_result(f"```json\n{raw}\n```"), sample)
        with self.assertRaises(ValueError):
            _topic_result("not json")

    async def test_classify_topic_returns_validated_decision_and_closes_session(self):
        expected = {
            "action": "continue",
            "topic_id": "topic-1",
            "title": "支付回调异常",
            "summary": "继续排查支付回调失败日志",
            "reason": "follow-up on payment callback",
            "clarification": "",
            "use_pending": False,
            "context_ids": ["om_1"],
        }
        result = await self.client.classify_topic(
            str(PROJECT_ROOT),
            {"current_message": {"text": "TOPIC_CLASSIFY_JSON:" + json.dumps(expected, ensure_ascii=False)}},
        )
        self.assertEqual(result, expected)

    async def test_classify_topic_rejects_any_tool_or_permission_attempt(self):
        with self.assertRaisesRegex(RuntimeError, "不允许的工具"):
            await self.client.classify_topic(
                str(PROJECT_ROOT),
                {"current_message": {"text": "TOPIC_TRY_TOOL"}},
            )
