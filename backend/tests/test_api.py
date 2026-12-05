"""Verify the same contracts served by uvicorn, using an isolated registry and queue."""

import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from app.dispatch_feature import (
    ACTIVE,
    COMPLETED,
    EXPIRED,
    FOLLOWED,
    PENDING,
    Delivery,
    Inquiry,
    Lease,
    Receipt,
    acknowledge,
    claim,
    database,
    enqueue,
    follow_up,
    job_detail,
    jobs,
    lease_lookup,
    submit_inquiry,
)
from app.intake_fields import PAYLOADS
from fastapi import HTTPException
from pydantic import ValidationError


class DispatchTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "deliveries.db")})
        )
        self.temp = temp

    def force_expire(self, job_id):
        """把某笔投递的当前租约直接置为到期，模拟 60 秒租约超时。"""
        past = time.time() - 1
        with database() as conn:
            row = conn.execute(
                "SELECT current_lease_id FROM deliveries WHERE id=?", (job_id,)
            ).fetchone()
            conn.execute(
                "UPDATE leases SET expires=? WHERE id=?",
                (past, row["current_lease_id"]),
            )

    def test_acknowledgement_and_replay(self):
        delivery = Delivery(reference="example", message="检查回执")
        original = enqueue(delivery)
        lease = claim(Lease(worker="one"))
        self.assertEqual(lease["id"], original["id"])
        with self.assertRaises(HTTPException) as error:
            acknowledge(original["id"], Receipt(token="stale"))
        self.assertEqual(error.exception.status_code, 409)
        acknowledge(original["id"], Receipt(token=lease["token"]))
        self.assertEqual(enqueue(delivery)["state"], "已完成")
        self.assertEqual(len(jobs()), 1)

    def test_field_contracts_match_openapi(self):
        for key, model in PAYLOADS.items():
            with self.subTest(key=key):
                schema = model.model_json_schema()
                values = {field: "记录" for field in schema["required"]}
                self.assertEqual(
                    model(**values).model_dump(by_alias=True, exclude_none=True), values
                )
                with self.assertRaises(ValidationError):
                    model(**(values | {"未知字段": "无效"}))
                with self.assertRaises(ValidationError):
                    model()

    # ----- 待领取归属：列表不得残留上一位执行者 -----------------------------

    def test_pending_job_drops_stale_worker_but_keeps_history(self):
        delivery = enqueue(Delivery(reference="RADIO-017", message="发送排期"))
        first = claim(Lease(worker="node-A"))
        self.assertEqual(first["worker"], "node-A")
        self.assertEqual(jobs()[0]["worker"], "node-A")
        self.assertEqual(jobs()[0]["state"], "执行中")

        self.force_expire(delivery["id"])

        listed = jobs()[0]
        # 待领取不应有当前执行者，即使本地记录里 A 确实领取过。
        self.assertEqual(listed["state"], "待领取")
        self.assertIsNone(listed["worker"])
        self.assertIsNone(listed["lease"])

        detail = job_detail(delivery["id"])
        # 历史经办仍要交代 A 确实领到过以及何时到期。
        self.assertEqual(len(detail["lease_history"]), 1)
        history = detail["lease_history"][0]
        self.assertEqual(history["worker"], "node-A")
        self.assertEqual(history["state"], EXPIRED)
        self.assertLessEqual(history["expires"], time.time())
        kinds = [event["kind"] for event in detail["events"]]
        self.assertIn("领取", kinds)
        self.assertIn("过期", kinds)

    # ----- 同一笔投递两份租约：甲过期、乙领取 -------------------------------

    def test_reclaim_creates_second_lease_without_overwriting_first(self):
        delivery = enqueue(Delivery(reference="RADIO-018", message="再次派出"))
        first = claim(Lease(worker="node-A"))
        self.force_expire(delivery["id"])
        second = claim(Lease(worker="node-B"))

        self.assertEqual(second["id"], delivery["id"])
        self.assertNotEqual(first["token"], second["token"])

        listed = jobs()[0]
        self.assertEqual(listed["state"], "执行中")
        self.assertEqual(listed["worker"], "node-B")

        detail = job_detail(delivery["id"])
        self.assertEqual([h["worker"] for h in detail["lease_history"]],
                         ["node-A", "node-B"])
        self.assertEqual(detail["lease_history"][0]["state"], EXPIRED)
        self.assertEqual(detail["lease_history"][1]["state"], ACTIVE)

    def test_stale_token_rejected_after_reclaim_but_b_lease_intact(self):
        delivery = enqueue(Delivery(reference="RADIO-019", message="旧凭据"))
        first = claim(Lease(worker="node-A"))
        self.force_expire(delivery["id"])
        second = claim(Lease(worker="node-B"))

        # A 拿着旧凭据回来确认，必须被拒绝。
        with self.assertRaises(HTTPException) as error:
            acknowledge(delivery["id"], Receipt(token=first["token"]))
        self.assertEqual(error.exception.status_code, 409)

        # 失败不能抹掉 B 已取得的有效租约。
        detail = job_detail(delivery["id"])
        self.assertEqual(detail["worker"], "node-B")
        self.assertEqual(detail["state"], "执行中")
        self.assertEqual(detail["lease"]["worker"], "node-B")
        self.assertEqual(detail["lease_history"][0]["state"], EXPIRED)
        self.assertEqual(detail["lease_history"][1]["state"], ACTIVE)

        # B 的有效凭据仍可正常确认。
        result = acknowledge(delivery["id"], Receipt(token=second["token"]))
        self.assertEqual(result["state"], "已完成")
        self.assertEqual(result["worker"], "node-B")

        finished = job_detail(delivery["id"])
        # 确认成功的投递仍要保存执行人。
        self.assertEqual(finished["state"], "已完成")
        self.assertEqual(finished["worker"], "node-B")
        self.assertEqual(finished["lease_history"][1]["state"], COMPLETED)

    def test_completion_replay_returns_original_state(self):
        delivery = enqueue(Delivery(reference="RADIO-020", message="幂等回执"))
        lease = claim(Lease(worker="node-B"))
        acknowledge(delivery["id"], Receipt(token=lease["token"]))
        # 重复提交同一有效完成回执，得到原状态、原执行人。
        replay = acknowledge(delivery["id"], Receipt(token=lease["token"]))
        self.assertEqual(replay["state"], "已完成")
        self.assertEqual(replay["worker"], "node-B")
        self.assertEqual(len(job_detail(delivery["id"])["lease_history"]), 1)

    def test_unknown_token_never_touches_valid_lease(self):
        delivery = enqueue(Delivery(reference="RADIO-021", message="伪造凭据"))
        lease = claim(Lease(worker="node-B"))
        with self.assertRaises(HTTPException) as error:
            acknowledge(delivery["id"], Receipt(token="deadbeef"))
        self.assertEqual(error.exception.status_code, 409)
        self.assertEqual(jobs()[0]["worker"], "node-B")
        # 别的投递的凭据也不能确认这一笔。
        enqueue(Delivery(reference="RADIO-022", message="另一笔"))
        other_lease = claim(Lease(worker="node-C"))
        with self.assertRaises(HTTPException):
            acknowledge(delivery["id"], Receipt(token=other_lease["token"]))
        # 被拒绝的外来/伪造凭据没有改动 B 的有效归属。
        self.assertEqual(job_detail(delivery["id"])["worker"], "node-B")
        self.assertEqual(job_detail(delivery["id"])["state"], "执行中")

    # ----- 租约登记查询：用可核对的当前领取回执确认接手人 -------------------

    def test_lease_lookup_identifies_current_owner(self):
        delivery = enqueue(Delivery(reference="RADIO-023", message="登记核对"))
        first = claim(Lease(worker="node-A"))
        self.force_expire(delivery["id"])
        second = claim(Lease(worker="node-B"))

        current = lease_lookup(second["token"])
        self.assertTrue(current["valid"])
        self.assertTrue(current["is_current"])
        self.assertEqual(current["worker"], "node-B")
        self.assertEqual(current["state"], ACTIVE)

        stale = lease_lookup(first["token"])
        self.assertFalse(stale["valid"])
        self.assertFalse(stale["is_current"])
        self.assertEqual(stale["worker"], "node-A")
        self.assertEqual(stale["state"], EXPIRED)

        with self.assertRaises(HTTPException) as error:
            lease_lookup("no-such-token")
        self.assertEqual(error.exception.status_code, 404)

    # ----- 查证：旧租约不能覆写归属，但可留痕；接手人可续查 ----------------

    def test_inquiry_from_expired_lease_and_follow_up_by_new_owner(self):
        delivery = enqueue(Delivery(reference="RADIO-024", message="出站未明"))
        first = claim(Lease(worker="node-A"))
        self.force_expire(delivery["id"])
        second = claim(Lease(worker="node-B"))

        # A 已出站、外部确认暂缺，仍能凭自己的旧凭据提交查证材料。
        inquiry = submit_inquiry(
            delivery["id"],
            Inquiry(token=first["token"], note="请求已送出，等待外部确认"),
        )
        self.assertEqual(inquiry["worker"], "node-A")
        self.assertEqual(inquiry["state"], PENDING)
        self.assertFalse(inquiry["already_followed"])
        self.assertEqual(inquiry["current_worker"], "node-B")

        # 提交查证没有改变 B 的归属。
        self.assertEqual(jobs()[0]["worker"], "node-B")

        detail = job_detail(delivery["id"])
        self.assertTrue(detail["pending_inquiry"])
        self.assertEqual(detail["inquiries"][0]["note"],
                         "请求已送出，等待外部确认")

        # 非当前接手人不能续查。
        with self.assertRaises(HTTPException):
            follow_up(delivery["id"], inquiry["id"],
                      Receipt(token=first["token"]))

        # B 凭当前有效凭据续查，明确该查证已有人接手。
        followed = follow_up(
            delivery["id"], inquiry["id"], Receipt(token=second["token"])
        )
        self.assertEqual(followed["state"], FOLLOWED)
        self.assertEqual(followed["followed_by"], "node-B")
        self.assertFalse(followed["already_followed"])

        # 续查幂等：再次提交返回原跟进记录。
        again = follow_up(
            delivery["id"], inquiry["id"], Receipt(token=second["token"])
        )
        self.assertTrue(again["already_followed"])
        self.assertEqual(again["followed_by"], "node-B")

        detail = job_detail(delivery["id"])
        self.assertFalse(detail["pending_inquiry"])
        self.assertIn("续查", [e["kind"] for e in detail["events"]])

    def test_inquiry_rejects_foreign_and_completed_lease(self):
        delivery = enqueue(Delivery(reference="RADIO-025", message="查证限制"))
        lease = claim(Lease(worker="node-B"))
        with self.assertRaises(HTTPException):
            submit_inquiry(delivery["id"],
                           Inquiry(token="forged", note="x"))
        acknowledge(delivery["id"], Receipt(token=lease["token"]))
        with self.assertRaises(HTTPException):
            submit_inquiry(delivery["id"],
                           Inquiry(token=lease["token"], note="已完成无需查"))

    def test_claim_returns_409_when_nothing_available(self):
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="node-Z"))
        self.assertEqual(error.exception.status_code, 409)


class LeaseRegistryMirrorTests(unittest.TestCase):
    """租约登记入口（workbench dispatch_lease 模块）与真实投递归属一致。"""

    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, {
            "DISPATCH_DB": str(Path(temp) / "deliveries.db"),
            "WORKBENCH_DB": str(Path(temp) / "workbench.db"),
        }))

    def test_claim_and_ack_mirror_current_owner(self):
        from app.store import store

        delivery = enqueue(Delivery(reference="RADIO-026", message="登记镜像"))
        lease = claim(Lease(worker="node-A"))
        rows = store.rows("dispatch_lease")
        entry = next(r for r in rows if r.get("租约凭据") == lease["token"])
        self.assertEqual(entry["批次编号"], "RADIO-026")
        self.assertEqual(entry["领取方"], "node-A")
        self.assertEqual(entry["租约状态"], ACTIVE)
        self.assertEqual(entry["负责人"], "node-A")

        acknowledge(delivery["id"], Receipt(token=lease["token"]))
        entry = next(
            r for r in store.rows("dispatch_lease")
            if r.get("租约凭据") == lease["token"]
        )
        self.assertEqual(entry["租约状态"], COMPLETED)
        self.assertEqual(entry["status"], "已确认")


class LegacyMigrationTests(unittest.TestCase):
    """旧的单行 deliveries 结构可平滑迁移，且保留领取痕迹。"""

    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.db_path = str(Path(temp) / "legacy.db")
        self.enterContext(patch.dict(os.environ, {"DISPATCH_DB": self.db_path}))

    def test_migrates_expired_claimed_and_done_rows(self):
        now = time.time()
        conn = sqlite3.connect(self.db_path)
        conn.execute(
            "CREATE TABLE deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE"
            " NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT,"
            " expires REAL, done INTEGER NOT NULL DEFAULT 0)"
        )
        conn.executemany(
            "INSERT INTO deliveries(id,reference,message,worker,token,expires,done)"
            " VALUES (?,?,?,?,?,?,?)",
            [
                (1, "EXPIRED-1", "过期领取", "node-A", "tok-a", now - 10, 0),
                (2, "DONE-1", "已完成", "node-B", "tok-b", now + 100, 1),
                (3, "FRESH-1", "从未领取", None, None, None, 0),
            ],
        )
        conn.commit()
        conn.close()

        listed = {row["reference"]: row for row in jobs()}
        self.assertEqual(listed["EXPIRED-1"]["state"], "待领取")
        self.assertIsNone(listed["EXPIRED-1"]["worker"])
        self.assertEqual(listed["DONE-1"]["state"], "已完成")
        self.assertEqual(listed["DONE-1"]["worker"], "node-B")
        self.assertEqual(listed["FRESH-1"]["state"], "待领取")
        self.assertIsNone(listed["FRESH-1"]["worker"])

        detail = job_detail(1)
        self.assertEqual(detail["lease_history"][0]["worker"], "node-A")
        self.assertEqual(detail["lease_history"][0]["state"], EXPIRED)

        # 迁移后仍可正常重新领取（领取取最早可领取的投递）。
        new_lease = claim(Lease(worker="node-C"))
        self.assertEqual(new_lease["reference"], "EXPIRED-1")
        self.assertEqual(job_detail(1)["worker"], "node-C")
        self.assertEqual(job_detail(1)["state"], "执行中")
        self.assertEqual(
            [h["worker"] for h in job_detail(1)["lease_history"]],
            ["node-A", "node-C"],
        )


if __name__ == "__main__":
    unittest.main()
