"""Compile admission belongs to native QueueFS, not recovered Task snapshots.

SQLite supports one consumer process: use separate worker clients on one mount,
then close it before testing startup recovery. Never treat a swallowed read error
as proof that a delivery was excluded.
"""

import asyncio
import json
import sqlite3
from contextlib import contextmanager
from unittest.mock import AsyncMock

import pytest

from openviking.server.identity import RequestContext, Role
from openviking.service.compile_service import CompileService
from openviking.service.external_task_service import ExternalTaskService
from openviking.service.fs_service import FSService
from openviking.service.task_domain import TaskPatch, TaskStatus, WorkState
from openviking.service.task_store import PersistentTaskStore
from openviking.service.task_tracker import TaskTracker
from openviking.service.task_work_index import extract_task_metadata
from openviking.storage.queuefs.external_task_processor import ExternalTaskProcessor
from openviking.storage.queuefs.process_result import ProcessOutcome
from openviking.storage.queuefs.queue_manager import QueueManager
from openviking_cli.exceptions import FailedPreconditionError
from openviking_cli.session.user_id import UserIdentifier
from openviking_cli.utils.config.open_viking_config import CompileApiConfig
from tests.test_task_tracker import _FakeAgfs

pytestmark = pytest.mark.asyncio
TARGET = "viking://resources/wiki"
QUEUE = QueueManager.EXTERNAL_TASK


@pytest.fixture
def tracker(monkeypatch):
    tracker = TaskTracker(PersistentTaskStore(_FakeAgfs()))
    monkeypatch.setattr("openviking.service.task_tracker._instance", tracker)
    return tracker


@contextmanager
def workers(monkeypatch, path, backend="sqlite"):
    import ragfs_python

    client = ragfs_python.RAGFSBindingClient()
    try:
        client.mount("queuefs", "/queue", {"backend": backend, "db_path": str(path)})
        producer = QueueManager(client)
        monkeypatch.setattr("openviking.storage.queuefs.get_queue_manager", lambda: producer)
        service = ExternalTaskService()
        service.register(CompileService(CompileApiConfig(), tasks=service, fs=FSService()))
        yield (
            service,
            producer.get_queue(QUEUE, allow_create=True),
            QueueManager(client).get_queue(QUEUE, allow_create=True),
        )
    finally:
        client.close()


def context(user, account="acme"):
    return RequestContext(user=UserIdentifier(account, user), role=Role.USER)


async def submit(service, user, target=TARGET, account="acme", **options):
    return await service.create(
        "compile", resource_id=None, payload={"to": target}, ctx=context(user, account), **options
    )


async def take(worker, expected=None):
    await worker._ensure_initialized()
    msg = await worker._read_queue_message()
    if expected is None:
        assert msg is None
    else:
        assert msg and msg["id"]
        payload = json.loads(msg["data"])
        assert payload["task_id"] == expected.task_id
        assert payload["account_id"] == expected.account_id
        assert payload["user_id"] == expected.user_id
    return msg


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
async def test_workers_exclude_same_account_target_but_not_other_keys(
    tracker, monkeypatch, tmp_path, backend
):
    with workers(monkeypatch, tmp_path / "queue.db", backend) as (service, a, b):
        first = await submit(service, "alice")
        second = await submit(service, "bob")
        assert (
            service.queue_serial_key(first)
            == '["acme","compile","target","viking://resources/wiki"]'
        )
        await b._ensure_initialized()
        claims = await asyncio.gather(a._read_queue_message(), b._read_queue_message())
        assert claims.count(None) == 1
        held = next(msg for msg in claims if msg)
        assert json.loads(held["data"])["task_id"] == first.task_id
        peer = b if claims[0] else a
        other = await submit(service, "bob", TARGET + "-other")
        independent = await take(peer, other)
        tenant = await submit(service, "alice", account="elsewhere")
        parallel = await take(peer, tenant)
        await peer.ack(independent["id"])
        await peer.ack(parallel["id"])
        await take(peer)
        await a.ack(held["id"])
        following = await take(peer, second)
        assert following["id"] != held["id"]
        await peer.ack(following["id"])
        await take(a)


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
async def test_retry_hands_original_to_peer_without_unlocking_successor(
    tracker, monkeypatch, tmp_path, backend
):
    with workers(monkeypatch, tmp_path / "queue.db", backend) as (service, a, b):
        first = await submit(service, "alice")
        second = await submit(service, "bob")
        held = await take(a, first)
        provider = service._provider("compile")
        provider.on_start = AsyncMock(return_value="busy")
        a.set_dequeue_handler(ExternalTaskProcessor(service))
        result = await a.process_dequeued(held)
        provider.on_start.assert_awaited_once()
        assert result.outcome is ProcessOutcome.RETRY
        summary = await tracker.get_work_summary(first.task_id, account_id="acme", user_id="alice")
        assert summary.queues[QUEUE].requeue_count == 1
        assert (
            await tracker.get_work_state(
                first.task_id,
                extract_task_metadata(held).work_id,
                account_id="acme",
                user_id="alice",
            )
            is WorkState.PENDING
        )
        await take(b)
        await a.settle_dequeued(held, result)
        await a.retry(held["id"])
        await a.ack(held["id"])
        replay = await take(b, first)
        assert replay == held
        await take(a)
        await b.ack(replay["id"])
        following = await take(a, second)
        await a.ack(following["id"])
        await take(b)


@pytest.mark.parametrize("fault", ["execution", "ack", "retry", "crash"])
async def test_unsettled_delivery_survives_restart(tracker, monkeypatch, tmp_path, fault):
    path = tmp_path / "queue.db"
    with workers(monkeypatch, path) as (service, a, b):
        first = await submit(service, "alice")
        second = await submit(service, "bob")
        held = await take(a, first)
        if fault == "execution":
            service.execute = AsyncMock(side_effect=OSError("durable auth unavailable"))
            a.set_dequeue_handler(ExternalTaskProcessor(service))
            with pytest.raises(OSError, match="durable auth unavailable"):
                await a.process_dequeued(held)
        elif fault in {"ack", "retry"}:
            write = AsyncMock(side_effect=OSError("write failed"))
            monkeypatch.setattr(a._async_agfs, "write", write)
            if fault == "ack":
                await a.ack(held["id"])
            else:
                with pytest.raises(OSError, match="write failed"):
                    await a.retry(held["id"])
            write.assert_awaited_once_with(f"{a.path}/{fault}", held["id"].encode())
        await take(b)
    with workers(monkeypatch, path) as (_, a, b):
        assert await take(b, first) == held
        await take(a)
        await b.ack(held["id"])
        following = await take(a, second)
        await a.ack(following["id"])
        await take(b)


async def test_interrupted_submission_recovery_enqueues_with_same_key(
    tracker, monkeypatch, tmp_path
):
    with workers(monkeypatch, tmp_path / "queue.db") as (service, a, b):
        with monkeypatch.context() as patch:
            patch.setattr(a, "enqueue", AsyncMock(side_effect=OSError("not published")))
            with pytest.raises(OSError, match="not published"):
                await submit(service, "alice", idempotency_key="recover", retry_enqueue=True)
        first = await submit(service, "bob")
        held = await take(b, first)
        recovered = await service.recover_submission(
            "compile", {"to": TARGET}, {}, context("alice"), "recover"
        )
        assert recovered is not None
        await take(a)
        await b.ack(held["id"])
        replay = await take(a, recovered)
        await a.ack(replay["id"])
        await take(b)


async def test_legacy_sqlite_requires_drain_not_implicit_serialization(monkeypatch, tmp_path):
    path = tmp_path / "legacy.db"
    # Pre-key SQLite schema and persisted message envelope, not a new keyed write.
    with sqlite3.connect(path) as db:
        db.execute("""CREATE TABLE queue_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT, queue_name TEXT NOT NULL,
            message_id TEXT NOT NULL, data TEXT NOT NULL, timestamp INTEGER NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending', processing_started_at INTEGER,
            created_at INTEGER DEFAULT (strftime('%s','now')))""")
        for mid, status in [("one", "processing"), ("two", "pending")]:
            payload = json.dumps({"task_id": mid, "account_id": "acme", "user_id": "alice"})
            envelope = json.dumps(
                {"id": mid, "data": list(payload.encode()), "timestamp": 1776411459}
            )
            db.execute(
                "INSERT INTO queue_messages(queue_name,message_id,data,timestamp,status) VALUES (?,?,?,1776411459,?)",
                (QUEUE, mid, envelope, status),
            )
        assert "serial_key" not in {
            row[1] for row in db.execute("PRAGMA table_info(queue_messages)")
        }
    db.close()
    with workers(monkeypatch, path) as (_, a, b):
        with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as db:
            query = "SELECT message_id FROM queue_messages WHERE queue_name=? AND serial_key IS NULL ORDER BY id"
            assert db.execute(query, (QUEUE,)).fetchall() == [("one",), ("two",)]
            await a._ensure_initialized()
            await b._ensure_initialized()
            # Negative control: neither legacy delivery excludes the other.
            for worker, mid in [(a, "one"), (b, "two")]:
                msg = await worker._read_queue_message()
                assert msg and msg["id"] == mid and json.loads(msg["data"])["task_id"] == mid
            assert len(db.execute(query, (QUEUE,)).fetchall()) == 2
            await a.ack("one")
            await b.ack("two")
            assert db.execute(query, (QUEUE,)).fetchall() == []
        db.close()


@pytest.mark.parametrize("stage", ["queued", "submitting", "polling"])
@pytest.mark.parametrize("runtime", [False, True])
@pytest.mark.parametrize("phase", [None, "prepared", "finishing", "finished"])
async def test_restart_claim_is_independent_of_task_snapshot(
    tracker, monkeypatch, tmp_path, stage, runtime, phase
):
    owner = {"account_id": "acme", "user_id": "alice"}
    path = tmp_path / "queue.db"
    with workers(monkeypatch, path) as (service, a, _):
        first = await submit(service, "alice")
        held = await take(a, first)
        second = await submit(service, "bob")
        await tracker.start(first.task_id, stage=stage, **owner)
        auth = {"compile_execution": {"phase": phase}}
        if runtime:
            auth["external_task_id"] = "runtime"
        await tracker.patch_task(first.task_id, TaskPatch(auth=auth), **owner)
        assert (await tracker.get(first.task_id, **owner)).stage == stage
        saved = await tracker.get_task_auth(first.task_id, **owner)
        assert all(saved[key] == value for key, value in auth.items())
    with workers(monkeypatch, path) as (_, a, b):
        assert await take(b, first) == held
        await take(a)
        await b.ack(held["id"])
        following = await take(a, second)
        await a.ack(following["id"])
        await take(b)


@pytest.mark.parametrize("auth", [None, [], "invalid", OSError("read failed")])
async def test_bad_auth_cannot_start_provider_or_block_unrelated_target(
    tracker, monkeypatch, tmp_path, auth
):
    with workers(monkeypatch, tmp_path / "queue.db") as (service, a, b):
        first = await submit(service, "alice")
        second = await submit(service, "bob")
        held = await take(a, first)
        provider = service._provider("compile")
        provider.on_start = AsyncMock()
        failed = isinstance(auth, OSError)
        with monkeypatch.context() as patch:
            patch.setattr(
                tracker,
                "get_task_auth",
                AsyncMock(side_effect=auth) if failed else AsyncMock(return_value=auth),
            )
            with pytest.raises(OSError if failed else FailedPreconditionError):
                await service._execute_once(first.task_id, "acme", "alice")
        provider.on_start.assert_not_awaited()
        other = await submit(service, "bob", TARGET + "-other")
        parallel = await take(b, other)
        await b.ack(parallel["id"])
        await take(b)
        await a.retry(held["id"])
        assert await take(b, first) == held
        await take(a)
        await b.ack(held["id"])
        following = await take(a, second)
        await a.ack(following["id"])
        await take(b)


async def test_cancellation_cleanup_failure_keeps_successor_blocked(tracker, monkeypatch, tmp_path):
    with workers(monkeypatch, tmp_path / "queue.db") as (service, a, b):
        first = await submit(service, "alice")
        second = await submit(service, "bob")
        held = await take(a, first)
        await tracker.cancel(first.task_id, account_id="acme", user_id="alice")
        a.set_dequeue_handler(ExternalTaskProcessor(service))
        service.cancel_recovered = AsyncMock(side_effect=[OSError("cleanup interrupted"), None])
        with pytest.raises(OSError, match="cleanup interrupted"):
            await a.process_dequeued(held)
        await take(b)
        await a.retry(held["id"])
        replay = await take(b, first)
        assert replay == held
        b.set_dequeue_handler(ExternalTaskProcessor(service))
        result = await b.process_dequeued(replay)
        assert result.outcome is ProcessOutcome.CANCELLED
        assert service.cancel_recovered.await_count == 2
        await take(a)
        await b.settle_dequeued(replay, result)
        following = await take(a, second)
        await a.ack(following["id"])
        await take(b)


@pytest.mark.parametrize("outcome", ["error", "result"])
@pytest.mark.parametrize("runtime", [True, False])
async def test_cancelled_snapshot_never_resubmits_or_releases_before_ack(
    tracker, monkeypatch, tmp_path, outcome, runtime
):
    path = tmp_path / "queue.db"
    with workers(monkeypatch, path) as (service, a, _):
        first = await submit(service, "alice")
        second = await submit(service, "bob")
        held = await take(a, first)
    with workers(monkeypatch, path) as (service, a, b):
        assert await take(b, first) == held
        first.status = TaskStatus.CANCELLED
        setattr(first, outcome, {"message": "cancelled"} if outcome == "result" else "cancelled")
        auth = {"external_task_id": "runtime"} if runtime else {}
        first.auth = auth
        provider = service._provider("compile")
        provider.on_cancel = AsyncMock()
        provider.submit = AsyncMock()
        with monkeypatch.context() as patch:
            patch.setattr(tracker, "get", AsyncMock(return_value=first))
            patch.setattr(tracker, "get_task_auth", AsyncMock(return_value=auth))
            result = await ExternalTaskProcessor(service).on_cancelled(held)
        assert result.outcome is ProcessOutcome.CANCELLED
        provider.on_cancel.assert_not_awaited()
        provider.submit.assert_not_awaited()
        await take(a)
        await b.settle_dequeued(held, result)
        following = await take(a, second)
        await a.ack(following["id"])
        await take(b)
