"""可持久化的交接队列。

每次领取都会生成一条独立租约，旧租约不会被新领取覆盖：
- ``deliveries`` 只保存投递本身与当前有效租约/完成执行者；
- ``leases`` 为每次领取保留一条凭据（token），并记录领取人、到期时间与状态；
- ``lease_events`` 保存领取、过期、接手与确认的完整经办轨迹；
- ``inquiries`` 保存执行者已出站但结果未明时的查证材料。

投递列表的当前执行者只来自“当前有效租约”或“完成执行者”，租约过期后
待领取的投递不再残留上一位执行者；历史经办则可通过投递详情逐条核对。
"""

from contextlib import contextmanager
import logging
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field, field_validator

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

logger = logging.getLogger("dispatch")

LEASE_SECONDS = 60
# 租约生命周期状态
ACTIVE = "生效中"
EXPIRED = "已过期"
SUPERSEDED = "已接手"
COMPLETED = "已确认"
# 查证跟进状态
PENDING = "待查证"
FOLLOWED = "已续查"


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class Inquiry(BaseModel):
    token: str = Field(min_length=1, max_length=100)
    note: str = Field(default="", max_length=2000)

    @field_validator("note")
    @classmethod
    def normalize_note(cls, value):
        return value.strip()


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    # 显式管理事务，DDL（迁移）与 BEGIN IMMEDIATE 才能在同一连接内共存。
    conn = sqlite3.connect(path, timeout=10, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        _ensure_schema(conn)
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
    finally:
        conn.close()


def _table_columns(conn, table):
    return {
        row["name"]
        for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
    }


def _ensure_schema(conn):
    """建表并把旧的单表结构迁移到租约历史结构。"""
    columns = _table_columns(conn, "deliveries")
    if columns and "current_lease_id" not in columns:
        _migrate_legacy(conn, columns)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS deliveries (
            id INTEGER PRIMARY KEY,
            reference TEXT UNIQUE NOT NULL,
            message TEXT NOT NULL,
            current_lease_id INTEGER,
            completed_lease_id INTEGER,
            done INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS leases (
            id INTEGER PRIMARY KEY,
            delivery_id INTEGER NOT NULL,
            worker TEXT NOT NULL,
            token TEXT UNIQUE NOT NULL,
            claimed_at REAL NOT NULL,
            expires REAL NOT NULL,
            released_at REAL,
            state TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS lease_events (
            id INTEGER PRIMARY KEY,
            delivery_id INTEGER NOT NULL,
            lease_id INTEGER,
            worker TEXT,
            kind TEXT NOT NULL,
            at REAL NOT NULL,
            detail TEXT
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS inquiries (
            id INTEGER PRIMARY KEY,
            delivery_id INTEGER NOT NULL,
            lease_id INTEGER NOT NULL,
            worker TEXT NOT NULL,
            note TEXT NOT NULL,
            at REAL NOT NULL,
            followed_by TEXT,
            followed_at REAL,
            state TEXT NOT NULL
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_leases_delivery ON leases(delivery_id)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_events_delivery ON lease_events(delivery_id)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_inquiries_delivery ON inquiries(delivery_id)"
    )


def _migrate_legacy(conn, columns):
    """旧 deliveries 单行结构 -> 投递 + 租约 + 事件，保留原自增主键。"""
    legacy = conn.execute("SELECT * FROM deliveries").fetchall()
    conn.execute("ALTER TABLE deliveries RENAME TO deliveries_legacy")
    conn.execute(
        """
        CREATE TABLE deliveries (
            id INTEGER PRIMARY KEY,
            reference TEXT UNIQUE NOT NULL,
            message TEXT NOT NULL,
            current_lease_id INTEGER,
            completed_lease_id INTEGER,
            done INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE leases (
            id INTEGER PRIMARY KEY,
            delivery_id INTEGER NOT NULL,
            worker TEXT NOT NULL,
            token TEXT UNIQUE NOT NULL,
            claimed_at REAL NOT NULL,
            expires REAL NOT NULL,
            released_at REAL,
            state TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE lease_events (
            id INTEGER PRIMARY KEY,
            delivery_id INTEGER NOT NULL,
            lease_id INTEGER,
            worker TEXT,
            kind TEXT NOT NULL,
            at REAL NOT NULL,
            detail TEXT
        )
        """
    )
    now = time.time()
    for row in legacy:
        done = bool(row["done"]) if "done" in columns else False
        conn.execute(
            "INSERT INTO deliveries(id,reference,message,done) VALUES (?,?,?,?)",
            (row["id"], row["reference"], row["message"], 1 if done else 0),
        )
        token = row["token"] if "token" in columns and row["token"] else None
        worker = row["worker"] if "worker" in columns and row["worker"] else None
        expires = row["expires"] if "expires" in columns and row["expires"] else None
        if not token or not worker or expires is None:
            continue
        if done:
            # 已完成：保留确认执行者，租约标记为已确认。
            lease_id = _insert_lease(
                conn, row["id"], worker, token, expires - LEASE_SECONDS,
                expires, expires, COMPLETED,
            )
            conn.execute(
                "UPDATE deliveries SET completed_lease_id=? WHERE id=?",
                (lease_id, row["id"]),
            )
            conn.execute(
                "INSERT INTO lease_events(delivery_id,lease_id,worker,kind,at,detail)"
                " VALUES (?,?,?,?,?,?)",
                (row["id"], lease_id, worker, "确认完成", expires, "迁移自历史记录"),
            )
        elif expires > now:
            lease_id = _insert_lease(
                conn, row["id"], worker, token, expires - LEASE_SECONDS,
                expires, None, ACTIVE,
            )
            conn.execute(
                "UPDATE deliveries SET current_lease_id=? WHERE id=?",
                (lease_id, row["id"]),
            )
            conn.execute(
                "INSERT INTO lease_events(delivery_id,lease_id,worker,kind,at,detail)"
                " VALUES (?,?,?,?,?,?)",
                (row["id"], lease_id, worker, "领取", expires - LEASE_SECONDS,
                 "迁移自历史记录"),
            )
        else:
            lease_id = _insert_lease(
                conn, row["id"], worker, token, expires - LEASE_SECONDS,
                expires, expires, EXPIRED,
            )
            conn.execute(
                "INSERT INTO lease_events(delivery_id,lease_id,worker,kind,at,detail)"
                " VALUES (?,?,?,?,?,?)",
                (row["id"], lease_id, worker, "过期", expires, "迁移自历史记录"),
            )
    conn.execute("DROP TABLE deliveries_legacy")


def _insert_lease(conn, delivery_id, worker, token, claimed_at, expires,
                  released_at, state):
    cursor = conn.execute(
        "INSERT INTO leases(delivery_id,worker,token,claimed_at,expires,"
        "released_at,state) VALUES (?,?,?,?,?,?,?)",
        (delivery_id, worker, token, claimed_at, expires, released_at, state),
    )
    return cursor.lastrowid


def _record_event(conn, delivery_id, lease_id, worker, kind, at, detail=None):
    conn.execute(
        "INSERT INTO lease_events(delivery_id,lease_id,worker,kind,at,detail)"
        " VALUES (?,?,?,?,?,?)",
        (delivery_id, lease_id, worker, kind, at, detail),
    )


def _lease_status(conn, lease, now):
    """把存储状态与时间结合，给出可核对的当前状态。"""
    state = lease["state"]
    if state == ACTIVE and lease["expires"] <= now:
        return EXPIRED
    return state


def _public_lease(conn, lease, now):
    if lease is None:
        return None
    return {
        "id": lease["id"],
        "worker": lease["worker"],
        "claimed_at": lease["claimed_at"],
        "expires": lease["expires"],
        "released_at": lease["released_at"],
        "state": _lease_status(conn, lease, now),
    }


def _current_lease(conn, delivery, now):
    lease_id = delivery["current_lease_id"]
    if lease_id is None:
        return None
    lease = conn.execute(
        "SELECT * FROM leases WHERE id=?", (lease_id,)
    ).fetchone()
    if lease is None:
        return None
    if _lease_status(conn, lease, now) != ACTIVE:
        return None
    return lease


def _expire_stale_leases(conn, now):
    """把已到期但仍是“生效中”的租约落成“已过期”，并写入经办事件。

    返回被置为过期的（投递, 租约）快照，供事务提交后镜像到租约登记入口。
    """
    stale = conn.execute(
        "SELECT * FROM leases WHERE state=? AND expires<=?", (ACTIVE, now)
    ).fetchall()
    expired = []
    for lease in stale:
        conn.execute(
            "UPDATE leases SET state=?,released_at=? WHERE id=?",
            (EXPIRED, lease["expires"], lease["id"]),
        )
        conn.execute(
            "UPDATE deliveries SET current_lease_id=NULL WHERE current_lease_id=?",
            (lease["id"],),
        )
        _record_event(
            conn, lease["delivery_id"], lease["id"], lease["worker"],
            "过期", lease["expires"],
        )
        delivery = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (lease["delivery_id"],)
        ).fetchone()
        expired.append((delivery, lease))
    return expired


def _public(conn, row, now):
    done = bool(row["done"])
    current = _current_lease(conn, row, now)
    if done:
        lease = None
        if row["completed_lease_id"] is not None:
            lease = conn.execute(
                "SELECT * FROM leases WHERE id=?", (row["completed_lease_id"],)
            ).fetchone()
        state = "已完成"
        # 确认成功的投递仍要保存执行人。
        worker = lease["worker"] if lease is not None else None
    elif current is not None:
        state = "执行中"
        worker = current["worker"]
    else:
        # 待领取不应残留上一位执行者。
        state = "待领取"
        worker = None
    return {
        "id": row["id"],
        "reference": row["reference"],
        "message": row["message"],
        "state": state,
        "worker": worker,
        "lease": _public_lease(conn, current, now),
    }


# --- 租约登记（workbench 资料模块）镜像 -------------------------------------

def _mirror_lease(delivery, lease, state, now, remark=None):
    """把一次领取/接手/过期同步到租约登记入口，供值守员按批次核对当前接手人。

    镜像失败不影响交接主流程；两条数据各自持久化，租约凭据始终是核对依据。
    """
    try:
        from app.store import store

        with store.edit("dispatch_lease"):
            rows = store.rows("dispatch_lease")
            entry = next(
                (r for r in rows if r.get("租约凭据") == lease["token"]), None
            )
            from datetime import datetime

            def stamp(value):
                return datetime.fromtimestamp(value).isoformat(timespec="seconds")

            old_note = entry.get("备注说明") if entry is not None else None
            inquiry_text = None
            if old_note and ("待查证" in old_note or "续查" in old_note):
                inquiry_text = old_note
            base_note = remark or f"{state}；领取于 {stamp(lease['claimed_at'])}"
            note = (
                f"{base_note}｜{inquiry_text}" if inquiry_text else base_note
            )
            values = {
                "批次编号": delivery["reference"],
                "领取方": lease["worker"],
                "租约到期": stamp(lease["expires"]),
                "完成标识": state,
                "登记编号": f"LEASE-{lease['id']:04d}",
                "负责人": lease["worker"],
                "生效版本": lease["token"],
                "租约凭据": lease["token"],
                "投递编号": delivery["id"],
                "租约状态": state,
                "备注说明": note,
            }
            if entry is None:
                entry = {
                    "id": max((int(r.get("id", 0)) for r in rows), default=0) + 1,
                }
                entry.update(values)
                rows.append(entry)
            else:
                entry.update(values)
            entry["status"] = "已确认" if state == COMPLETED else "待确认"
            entry["pending"] = state not in (COMPLETED, SUPERSEDED, EXPIRED)
            entry["abnormal"] = state in (EXPIRED, SUPERSEDED)
    except Exception:  # pragma: no cover - 镜像只做旁路记录
        logger.exception("租约登记镜像失败 delivery=%s token=%s",
                         delivery["id"], lease["token"])


def _mirror_inquiry(delivery, lease, inquiry, now, followed_by=None):
    try:
        from app.store import store

        with store.edit("dispatch_lease"):
            entry = next(
                (r for r in store.rows("dispatch_lease")
                 if r.get("租约凭据") == lease["token"]),
                None,
            )
            if entry is None:
                return
            tag = "已有人续查" if followed_by else "待查证"
            inquiry_text = (
                f"{tag}：{inquiry['note'] or '执行者已出站、外部确认暂缺'}"
            )
            state = entry.get("租约状态", "")
            entry["备注说明"] = (
                f"{state}；{inquiry_text}" if state else inquiry_text
            )
            entry["pending"] = followed_by is None
            if followed_by:
                entry["abnormal"] = False
    except Exception:  # pragma: no cover - 镜像只做旁路记录
        logger.exception("查证镜像失败 delivery=%s", delivery["id"])


# --- 投递 -------------------------------------------------------------------

@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message) VALUES (?,?) "
            "ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return _public(conn, row, time.time())


@router.get("/jobs")
def jobs():
    with database() as conn:
        now = time.time()
        expired = _expire_stale_leases(conn, now)
        result = [
            _public(conn, row, now)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]
    for delivery, lease in expired:
        _mirror_lease(delivery, lease, EXPIRED, now)
    return result


@router.get("/jobs/{job_id}")
def job_detail(job_id: int):
    """投递详情：当前归属 + 每次领取的历史经办（含到期时间）。"""
    with database() as conn:
        now = time.time()
        expired = _expire_stale_leases(conn, now)
        row = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (job_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        history = [
            _public_lease(conn, lease, now)
            for lease in conn.execute(
                "SELECT * FROM leases WHERE delivery_id=? ORDER BY id", (job_id,)
            )
        ]
        events = [
            {
                "id": event["id"],
                "lease_id": event["lease_id"],
                "worker": event["worker"],
                "kind": event["kind"],
                "at": event["at"],
                "detail": event["detail"],
            }
            for event in conn.execute(
                "SELECT * FROM lease_events WHERE delivery_id=? ORDER BY id",
                (job_id,),
            )
        ]
        inquiries = [
            _public_inquiry(item)
            for item in conn.execute(
                "SELECT * FROM inquiries WHERE delivery_id=? ORDER BY id", (job_id,)
            )
        ]
        result = _public(conn, row, now)
        result["lease_history"] = history
        result["events"] = events
        result["inquiries"] = inquiries
        result["pending_inquiry"] = any(
            item["state"] == PENDING for item in inquiries
        )
    for delivery, lease in expired:
        _mirror_lease(delivery, lease, EXPIRED, now)
    return result


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        expired = _expire_stale_leases(conn, now)
        row = conn.execute(
            "SELECT * FROM deliveries WHERE done=0 AND current_lease_id IS NULL "
            "ORDER BY id LIMIT 1"
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        token = uuid4().hex
        expires = now + LEASE_SECONDS
        lease_id = _insert_lease(
            conn, row["id"], item.worker, token, now, expires, None, ACTIVE
        )
        conn.execute(
            "UPDATE deliveries SET current_lease_id=? WHERE id=?",
            (lease_id, row["id"]),
        )
        _record_event(conn, row["id"], lease_id, item.worker, "领取", now)
        delivery = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (row["id"],)
        ).fetchone()
        lease = conn.execute(
            "SELECT * FROM leases WHERE id=?", (lease_id,)
        ).fetchone()
    for old_delivery, old_lease in expired:
        # 上一位执行者的租约登记为终态，值守员看到的接手人即新领取者。
        _mirror_lease(old_delivery, old_lease, EXPIRED, now)
    _mirror_lease(delivery, lease, ACTIVE, now)
    return {
        "id": row["id"],
        "reference": row["reference"],
        "worker": item.worker,
        "token": token,
        "lease_id": lease_id,
        "claimed_at": now,
        "expires": expires,
    }


def _find_lease_by_token(conn, token):
    return conn.execute(
        "SELECT * FROM leases WHERE token=?", (token,)
    ).fetchone()


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (job_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        lease = _find_lease_by_token(conn, receipt.token)
        # 旧租约/伪造凭据一律拒绝，且不触碰当前有效租约。
        if lease is None or lease["delivery_id"] != job_id:
            raise HTTPException(409, "租约凭据无效，重新领取后确认")
        if row["done"]:
            # 已完成的投递：同一有效回执幂等返回原状态；他人回执拒绝。
            if row["completed_lease_id"] != lease["id"]:
                raise HTTPException(409, "投递已由其他执行者确认完成")
            delivery = row
            completed_lease = conn.execute(
                "SELECT * FROM leases WHERE id=?", (row["completed_lease_id"],)
            ).fetchone()
            mirror_state = COMPLETED
        else:
            status = _lease_status(conn, lease, now)
            if status != ACTIVE:
                raise HTTPException(409, f"租约{status}，重新领取后确认")
            conn.execute(
                "UPDATE deliveries SET done=1,completed_lease_id=?,"
                "current_lease_id=NULL WHERE id=?",
                (lease["id"], job_id),
            )
            conn.execute(
                "UPDATE leases SET state=?,released_at=? WHERE id=?",
                (COMPLETED, now, lease["id"]),
            )
            _record_event(
                conn, job_id, lease["id"], lease["worker"], "确认完成", now
            )
            delivery = conn.execute(
                "SELECT * FROM deliveries WHERE id=?", (job_id,)
            ).fetchone()
            completed_lease = lease
            mirror_state = COMPLETED
    _mirror_lease(delivery, completed_lease, mirror_state, now)
    return {"id": job_id, "state": "已完成", "worker": completed_lease["worker"]}


@router.get("/leases/lookup")
def lease_lookup(token: str):
    """租约登记查询：用可核对的当前领取回执确认接手人。"""
    with database() as conn:
        now = time.time()
        lease = _find_lease_by_token(conn, token)
        if lease is None:
            raise HTTPException(404, "未找到该领取回执对应的租约")
        delivery = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (lease["delivery_id"],)
        ).fetchone()
        status = _lease_status(conn, lease, now)
        current = _current_lease(conn, delivery, now)
        is_current = current is not None and current["id"] == lease["id"]
        return {
            "token": token,
            "valid": status == ACTIVE and is_current,
            "state": status,
            "is_current": is_current,
            "delivery_id": lease["delivery_id"],
            "reference": delivery["reference"],
            "worker": lease["worker"],
            "claimed_at": lease["claimed_at"],
            "expires": lease["expires"],
        }


def _public_inquiry(row):
    return {
        "id": row["id"],
        "delivery_id": row["delivery_id"],
        "lease_id": row["lease_id"],
        "worker": row["worker"],
        "note": row["note"],
        "at": row["at"],
        "state": row["state"],
        "followed_by": row["followed_by"],
        "followed_at": row["followed_at"],
    }


@router.post("/jobs/{job_id}/inquiries")
def submit_inquiry(job_id: int, inquiry: Inquiry):
    """已出站且结果未明的执行者凭自己的租约凭据提交查证材料。

    旧租约不能覆写新接手人的归属，但仍允许为自己的尝试留痕。
    """
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (job_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        lease = _find_lease_by_token(conn, inquiry.token)
        if lease is None or lease["delivery_id"] != job_id:
            raise HTTPException(409, "租约凭据无效，无法提交查证")
        if lease["state"] == COMPLETED:
            raise HTTPException(409, "该租约已确认完成，无需查证")
        cursor = conn.execute(
            "INSERT INTO inquiries(delivery_id,lease_id,worker,note,at,state)"
            " VALUES (?,?,?,?,?,?)",
            (job_id, lease["id"], lease["worker"], inquiry.note, now, PENDING),
        )
        _record_event(
            conn, job_id, lease["id"], lease["worker"], "提交查证", now,
            inquiry.note or None,
        )
        saved = conn.execute(
            "SELECT * FROM inquiries WHERE id=?", (cursor.lastrowid,)
        ).fetchone()
        # 接手人据此判断：这条查证是否已有人续查；完整待办可查投递详情的
        # inquiries / pending_inquiry。新建的查证必然尚未被续查。
        current = _current_lease(conn, row, now)
        result = _public_inquiry(saved)
        result["already_followed"] = saved["state"] == FOLLOWED
        result["current_worker"] = current["worker"] if current else None
        lease_row = lease
        inquiry_row = saved
    _mirror_inquiry(row, lease_row, inquiry_row, now)
    return result


@router.post("/jobs/{job_id}/inquiries/{inquiry_id}/follow-up")
def follow_up(job_id: int, inquiry_id: int, receipt: Receipt):
    """当前接手人续查一条查证材料，明确该笔查证已有人接手。"""
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (job_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        target = conn.execute(
            "SELECT * FROM inquiries WHERE id=? AND delivery_id=?",
            (inquiry_id, job_id),
        ).fetchone()
        if target is None:
            raise HTTPException(404, "查证材料不存在")
        lease = _find_lease_by_token(conn, receipt.token)
        if lease is None or lease["delivery_id"] != job_id:
            raise HTTPException(409, "租约凭据无效，无法续查")
        current = _current_lease(conn, row, now)
        if current is None or current["id"] != lease["id"]:
            raise HTTPException(409, "只有当前有效租约的接手人可以续查")
        if target["state"] == FOLLOWED:
            # 幂等：原记录已有人续查时返回原跟进信息。
            result = _public_inquiry(target)
            result["already_followed"] = True
            return result
        conn.execute(
            "UPDATE inquiries SET state=?,followed_by=?,followed_at=? WHERE id=?",
            (FOLLOWED, lease["worker"], now, target["id"]),
        )
        _record_event(
            conn, job_id, lease["id"], lease["worker"], "续查", now,
            f"查证 {target['id']}",
        )
        saved = conn.execute(
            "SELECT * FROM inquiries WHERE id=?", (target["id"],)
        ).fetchone()
        # 查证材料归属发起者的租约，跟进备注也写回那条租约登记，
        # 不污染当前接手人自己的租约记录。
        origin_lease = conn.execute(
            "SELECT * FROM leases WHERE id=?", (target["lease_id"],)
        ).fetchone()
        result = _public_inquiry(saved)
        result["already_followed"] = False
        inquiry_row = saved
        lease_row = origin_lease
    _mirror_inquiry(row, lease_row, inquiry_row, now, followed_by=lease["worker"])
    return result
