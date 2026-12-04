# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0
"""Shared mount database persistence, account isolation, and concurrency."""

import asyncio
import json
import sqlite3
import subprocess
import sys
import threading
from contextlib import closing
from dataclasses import astuple, replace
from pathlib import Path

import pytest

from openviking.server.identity import RequestContext, Role
from openviking.storage import live_context_mount_store as mount_storage
from openviking.storage.live_context_mount_store import (
    LiveContextMountRecord,
    LiveContextMountStore,
    resolve_mount_database_path,
)
from openviking_cli.session.user_id import UserIdentifier
from scripts.maintenance.live_context_mount_store.migrate_to_shared import migrate

URI = "viking://resources/live.md"
TOOL = "viking://agent/tools/weather/current.json"


@pytest.fixture
def db_path(tmp_path):
    return resolve_mount_database_path(tmp_path / "agfs")


@pytest.fixture
async def store(db_path):
    store = LiveContextMountStore(db_path)
    await store.initialize()
    return store


async def test_missing_database_queries_and_removal_do_not_create_files(db_path, monkeypatch):
    ctx = RequestContext(user=UserIdentifier("default", "alice"), role=Role.ROOT)

    def unexpected_connect(*args, **kwargs):
        pytest.fail("An unused mount database must not be opened or created")

    monkeypatch.setattr(sqlite3, "connect", unexpected_connect)
    store = LiveContextMountStore(db_path)
    assert await store.get(URI, ctx) is None
    assert await store.list(ctx, tools_roots=("viking://agent/tools",)) == []
    assert await store.snapshot(ctx) == []
    await store.restore_snapshot([], ["resources"], ctx)
    await store.remove(URI, ctx, recursive=True)
    assert not db_path.parent.exists()


async def test_first_concurrent_mounts_initialize_database_once(db_path, monkeypatch):
    store = LiveContextMountStore(db_path)
    initialize = store._initialize_sync
    calls = []

    def track_initialize():
        calls.append(True)
        initialize()

    monkeypatch.setattr(store, "_initialize_sync", track_initialize)

    async def mount(account):
        ctx = RequestContext(user=UserIdentifier(account, "alice"), role=Role.ROOT)
        record = LiveContextMountRecord(
            URI, "weather", "current", TOOL, "v1", "{}", "{}", "original", "alice"
        )
        await store.upsert(record, ctx)
        return ctx, record

    records = await asyncio.gather(mount("first"), mount("second"))
    assert len(calls) == 1
    for ctx, record in records:
        assert await store.get(URI, ctx) == record
    with closing(sqlite3.connect(db_path)) as connection:
        assert connection.execute("PRAGMA journal_mode").fetchone()[0] == "wal"


async def test_schema_is_ready_before_database_is_visible(db_path, monkeypatch):
    writer, reader = LiveContextMountStore(db_path), LiveContextMountStore(db_path)
    ctx = RequestContext(UserIdentifier("default", "alice"), Role.ROOT)
    record = LiveContextMountRecord(
        URI, "weather", "current", TOOL, "v1", "{}", "{}", "now", "alice"
    )
    staged, publish = threading.Event(), threading.Event()
    link = mount_storage.link

    def publish_database(source, destination):
        assert destination == db_path
        with closing(sqlite3.connect(f"{source.as_uri()}?mode=ro", uri=True)) as connection:
            assert connection.execute("SELECT count(*) FROM live_context_nodes").fetchone() == (0,)
        staged.set()
        assert publish.wait(10)
        link(source, destination)

    monkeypatch.setattr(mount_storage, "link", publish_database)
    task = asyncio.create_task(writer.upsert(record, ctx))
    try:
        assert await asyncio.to_thread(staged.wait, 5)
        assert not db_path.exists()
        assert await reader.get(URI, ctx) is None
        assert await reader.list(ctx, tools_roots=("viking://agent/tools",)) == []
    finally:
        publish.set()
        await asyncio.wait_for(task, 10)
    assert await reader.get(URI, ctx) == record
    assert sorted(db_path.parent.glob(".live-context-init-*")) == []


async def test_initial_publication_failure_leaves_no_database_and_can_retry(db_path, monkeypatch):
    store = LiveContextMountStore(db_path)
    link = mount_storage.link

    def fail(source, destination):
        assert source.is_file() and destination == db_path and not destination.exists()
        raise OSError("publication interrupted")

    monkeypatch.setattr(mount_storage, "link", fail)
    with pytest.raises(OSError, match="publication interrupted"):
        await store.initialize()
    assert list(db_path.parent.iterdir()) == []
    monkeypatch.setattr(mount_storage, "link", link)
    await store.initialize()
    assert db_path.is_file()


@pytest.mark.parametrize("corrupt", [False, True])
async def test_existing_incorrect_database_is_not_hidden_or_recreated(db_path, corrupt):
    db_path.parent.mkdir(parents=True)
    if corrupt:
        db_path.write_bytes(b"not a SQLite database")
    else:
        with closing(sqlite3.connect(db_path)) as connection:
            connection.execute("CREATE TABLE unrelated (id INTEGER PRIMARY KEY)")
    before = db_path.read_bytes()
    ctx = RequestContext(UserIdentifier("default", "alice"), Role.ROOT)
    store = LiveContextMountStore(db_path)
    with pytest.raises(sqlite3.DatabaseError):
        await store.get(URI, ctx)
    with pytest.raises(sqlite3.DatabaseError):
        await store.list(ctx, tools_roots=("viking://agent/tools",))
    with pytest.raises(sqlite3.DatabaseError):
        await store.initialize()
    assert db_path.read_bytes() == before


async def test_independent_first_writers_do_not_replace_the_published_database(db_path):
    script = """
import asyncio
import sys
from pathlib import Path
from openviking.server.identity import RequestContext, Role
from openviking.storage import live_context_mount_store as storage
from openviking_cli.session.user_id import UserIdentifier

path, uri, tool, peer = sys.argv[1:]
link = storage.link
def publish(staged, destination):
    print('staged', flush=True)
    if sys.stdin.readline().strip() != 'publish':
        raise RuntimeError('missing publication directive')
    link(staged, destination)
storage.link = publish
ctx = RequestContext(UserIdentifier('default', 'alice'), Role.ROOT)
store = storage.LiveContextMountStore(Path(path))
record = storage.LiveContextMountRecord(uri, 'weather', 'current', tool, 'v1', '{}', '{}', 'now', peer)
asyncio.run(store.upsert(record, ctx))
"""
    peers = ("first", "second")
    processes = []
    try:
        for peer in peers:
            processes.append(
                await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-c",
                    script,
                    str(db_path),
                    f"{URI}/{peer}",
                    TOOL,
                    peer,
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
            )
        for process in processes:
            assert await asyncio.wait_for(process.stdout.readline(), 15) == b"staged\n"
        assert not db_path.exists()
        # Both processes have independently prepared a DB. Complete the first
        # transaction before releasing the second candidate to prove no overwrite.
        for process in processes:
            _, stderr = await asyncio.wait_for(process.communicate(b"publish\n"), 15)
            assert process.returncode == 0, stderr.decode()
    finally:
        for process in processes:
            if process.returncode is None:
                process.kill()
                await process.wait()
    ctx = RequestContext(UserIdentifier("default", "alice"), Role.ROOT)
    reader = LiveContextMountStore(db_path)
    rows = await reader.list(ctx, tools_roots=("viking://agent/tools",))
    assert [row.user_id for row in rows] == list(peers)


async def test_existing_database_queries_only_use_read_only_connections(
    store, db_path, monkeypatch
):
    ctx = RequestContext(user=UserIdentifier("default", "alice"), role=Role.ROOT)
    other = RequestContext(user=UserIdentifier("other", "alice"), role=Role.ROOT)
    record = LiveContextMountRecord(
        URI, "weather", "current", TOOL, "v1", "{}", "{}", "original", "alice"
    )
    # Keep the database open so reader queries must see committed WAL contents.
    with closing(sqlite3.connect(db_path)):
        await store.upsert(record, ctx)
        reader = LiveContextMountStore(db_path)
        connect = sqlite3.connect

        def read_only_connect(database, **kwargs):
            assert database.endswith("?mode=ro")
            return connect(database, **kwargs)

        monkeypatch.setattr(sqlite3, "connect", read_only_connect)
        assert await reader.get(URI, ctx) == record
        assert await reader.get(URI, other) is None
        assert await reader.list(ctx, tools_roots=("viking://agent/tools",)) == [record]
        assert await reader.list(other, tools_roots=("viking://agent/tools",)) == []
        assert await reader.snapshot(ctx) == [record]
        assert await reader.snapshot(other) == []
        with reader._database() as connection:
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                connection.execute("DELETE FROM live_context_nodes")


async def test_failed_initialization_can_be_retried(db_path, monkeypatch):
    store = LiveContextMountStore(db_path)
    initialize = store._initialize_sync
    calls = []

    def fail_once():
        calls.append(True)
        if len(calls) == 1:
            raise sqlite3.OperationalError("unable to open database file")
        initialize()

    monkeypatch.setattr(store, "_initialize_sync", fail_once)
    ctx = RequestContext(user=UserIdentifier("default", "alice"), role=Role.ROOT)
    record = LiveContextMountRecord(
        URI, "weather", "current", TOOL, "v1", "{}", "{}", "original", "alice"
    )
    with pytest.raises(sqlite3.OperationalError, match="unable to open"):
        await store.upsert(record, ctx)
    await store.upsert(record, ctx)
    assert await store.get(URI, ctx) == record


async def test_reads_shared_mount_database(store, db_path):
    ctx = RequestContext(user=UserIdentifier("default", "alice"), role=Role.ROOT)
    assert db_path.parts[-3:] == ("_system", "live_context", "live_context_nodes.db")
    with closing(sqlite3.connect(db_path)) as connection, connection:
        assert connection.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        connection.execute(
            "INSERT INTO live_context_nodes VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                ctx.account_id,
                URI,
                "weather",
                "current",
                TOOL,
                "v1",
                '{"city":"北京"}',
                '{"title":"Weather"}',
                "original",
                "alice",
            ),
        )
    record = await store.get(URI, ctx)
    assert record is not None
    assert record.created_at == "original"
    assert record.args_json == '{"city":"北京"}'
    assert record.user_id == "alice"
    editor = RequestContext(user=UserIdentifier("default", "bob"), role=Role.ROOT)
    async with store.lock(editor):
        await store.upsert(replace(record, input_revision="v2", user_id="bob"), editor)
    reopened = LiveContextMountStore(db_path)
    await reopened.initialize()
    assert await reopened.get(URI, ctx) == replace(record, input_revision="v2")


async def test_same_uri_is_isolated_by_account(store):
    first = RequestContext(user=UserIdentifier("first", "alice"), role=Role.ROOT)
    second = RequestContext(user=UserIdentifier("second", "alice"), role=Role.ROOT)
    record = LiveContextMountRecord(
        URI, "weather", "current", TOOL, "v1", "{}", "{}", "original", "alice"
    )
    for ctx in (first, second):
        async with store.lock(ctx):
            await store.upsert(record, ctx)
    await store.upsert(replace(record, input_revision="v2"), first)
    assert (await store.get(URI, first)).input_revision == "v2"
    assert await store.get(URI, second) == record
    for ctx in (first, second):
        records = await store.list(
            ctx, tools_roots=("viking://agent/tools",), mcp_name="weather", tool_name="current"
        )
        assert len(records) == 1
        assert records[0].input_revision == ("v2" if ctx == first else "v1")
        assert records[0].user_id == "alice"
    async with store.lock(first):
        await store.remove(URI, first, recursive=False)
    assert await store.get(URI, first) is None
    assert await store.get(URI, second) == record


async def test_recursive_remove_is_scoped_to_account(store):
    first = RequestContext(user=UserIdentifier("first", "alice"), role=Role.ROOT)
    second = RequestContext(user=UserIdentifier("second", "alice"), role=Role.ROOT)
    root = "viking://resources/live_%"
    uris = (root, root + "/nested/live.md", root + "-sibling/live.md")
    for ctx in (first, second):
        for uri in uris:
            await store.upsert(
                LiveContextMountRecord(
                    uri, "weather", "current", TOOL, "v1", "{}", "{}", "old", "alice"
                ),
                ctx,
            )
    await store.remove(root, first, recursive=True)
    assert await store.get(uris[0], first) is None
    assert await store.get(uris[1], first) is None
    assert await store.get(uris[2], first) is not None
    assert len(await store.list(second, tools_roots=("viking://agent/tools",))) == 3


async def test_concurrent_accounts_and_store_instances_preserve_all_records(store, db_path):
    second = LiveContextMountStore(db_path)
    await second.initialize()
    stores = (store, second)

    async def write(index):
        ctx = RequestContext(user=UserIdentifier(f"account-{index}", "alice"), role=Role.ROOT)
        record = LiveContextMountRecord(
            URI, "weather", "current", TOOL, str(index), "{}", "{}", "original", "alice"
        )
        await asyncio.to_thread(lambda: asyncio.run(stores[index % 2].upsert(record, ctx)))
        return ctx, record

    records = await asyncio.gather(*(write(index) for index in range(8)))
    for ctx, record in records:
        assert await store.get(URI, ctx) == record
    with closing(sqlite3.connect(db_path)) as connection:
        assert connection.execute("SELECT COUNT(*) FROM live_context_nodes").fetchone()[0] == 8
        columns = connection.execute("PRAGMA index_info(idx_live_context_nodes_tool)").fetchall()
        assert [column[2] for column in columns] == ["account_id", "mcp_name", "tool_name"]


async def _seed_legacy_database(watch_vfs, tmp_path, account, record):
    database = tmp_path / f"{account}.sqlite3"
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute(
            """CREATE TABLE live_context_nodes (
                node_uri TEXT PRIMARY KEY, mcp_name TEXT NOT NULL, tool_name TEXT NOT NULL,
                tool_uri TEXT NOT NULL, input_revision TEXT NOT NULL, args_json TEXT NOT NULL,
                data TEXT NOT NULL, created_at TEXT NOT NULL
            )"""
        )
        connection.execute(
            "INSERT INTO live_context_nodes VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            astuple(record)[:-1],
        )
    path = f"/local/{account}/_system/live_context_nodes.dat"
    raw = database.read_bytes()
    await watch_vfs._async_agfs.ensure_parent_dirs(path)
    await watch_vfs._async_agfs.write(path, raw)
    return path, raw


async def test_migration_checks_then_merges_accounts_and_retains_sources(
    watch_vfs, tmp_path, db_path
):
    record = LiveContextMountRecord(
        URI, "weather", "current", TOOL, "v1", "{}", "{}", "original", None
    )
    accounts = ("first", "second")
    sources = [
        await _seed_legacy_database(watch_vfs, tmp_path, account, record) for account in accounts
    ]
    agfs = watch_vfs._async_agfs
    assert await migrate(agfs, db_path, list(accounts), execute=False) == {"first": 1, "second": 1}
    assert not db_path.exists()
    assert await migrate(agfs, db_path, list(accounts), execute=True) == {"first": 1, "second": 1}
    assert await migrate(agfs, db_path, list(accounts), execute=True) == {"first": 1, "second": 1}
    store = LiveContextMountStore(db_path)
    for account in accounts:
        ctx = RequestContext(user=UserIdentifier(account, "alice"), role=Role.ROOT)
        assert await store.get(URI, ctx) == record
    for path, raw in sources:
        assert await agfs.read(path) == raw


async def test_migration_conflict_leaves_shared_database_unchanged(
    watch_vfs, tmp_path, store, db_path
):
    record = LiveContextMountRecord(
        URI, "weather", "current", TOOL, "v1", "{}", "{}", "original", None
    )
    for account in ("first", "second"):
        await _seed_legacy_database(watch_vfs, tmp_path, account, record)
    second = RequestContext(user=UserIdentifier("second", "alice"), role=Role.ROOT)
    current = replace(record, input_revision="current")
    await store.upsert(current, second)
    for execute in (False, True):
        with pytest.raises(ValueError, match="conflicts with source"):
            await migrate(watch_vfs._async_agfs, db_path, ["first", "second"], execute=execute)
    first = RequestContext(user=UserIdentifier("first", "alice"), role=Role.ROOT)
    assert await store.get(URI, first) is None
    assert await store.get(URI, second) == current


async def test_migration_cli_loads_config_and_writes_shared_database(watch_vfs, tmp_path, db_path):
    record = LiveContextMountRecord(
        URI, "weather", "current", TOOL, "v1", "{}", "{}", "original", None
    )
    await _seed_legacy_database(watch_vfs, tmp_path, "first", record)
    config = tmp_path / "ov.conf"
    config.write_text(
        json.dumps(
            {
                "storage": {"workspace": str(tmp_path / "agfs"), "agfs": {"backend": "local"}},
                "vlm": {"provider": "openai", "model": "test-vlm", "api_key": "test-key"},
                "embedding": {
                    "dense": {
                        "provider": "openai",
                        "model": "test-embedder",
                        "api_key": "test-key",
                        "dimension": 1024,
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    command = [
        sys.executable,
        "-m",
        "scripts.maintenance.live_context_mount_store.migrate_to_shared",
        "--config",
        str(config),
        "--account-id",
        "first",
    ]
    ctx = RequestContext(user=UserIdentifier("first", "alice"), role=Role.ROOT)
    store = LiveContextMountStore(db_path)
    for execute in (False, True):
        result = await asyncio.to_thread(
            subprocess.run,
            command + (["--execute"] if execute else []),
            cwd=Path(__file__).resolve().parents[2],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        assert "first: 1 mount records" in result.stdout
        assert str(db_path) in result.stdout
        if execute:
            assert await store.get(URI, ctx) == record
        else:
            assert not db_path.exists()
