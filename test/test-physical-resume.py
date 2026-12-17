#!/usr/bin/env python3
"""Run the physical-WAL capture fault campaign against disposable Postgres."""

import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import secrets
import select
import shutil
import signal
import socket
import struct
import subprocess
import tempfile
import time


def run(*args, env=None, seconds=20):
    result = subprocess.run(args, check=False, capture_output=True, text=True,
                            env=env, timeout=seconds)
    if result.returncode:
        raise RuntimeError(
            f"command exited {result.returncode}: {args!r}\n"
            f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
    return result.stdout.strip()


def wait_for(predicate, label):
    deadline = time.monotonic() + 10
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError(f"timed out waiting for {label}")
        time.sleep(0.05)


def lsn(value):
    high, low = value.split("/")
    return (int(high, 16) << 32) | int(low, 16)


def format_lsn(value):
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"


def wal_frames(directory):
    """Read the confirmed prefix of the pinned wal-rs v0.1.0 format."""
    path = directory / "MANIFEST"
    if not path.exists():
        return
    manifest = path.read_bytes()
    magic, version, remaining, _ = struct.unpack("<IIQI", manifest)
    assert (magic, version) == (0x52534D4E, 1)
    sequence = 0
    segment = 0
    while remaining:
        with (directory / f"seg-{segment}.wal").open("rb") as stream:
            while remaining and (header := stream.read(20)):
                magic, actual, size, _ = struct.unpack("<IQII", header)
                assert magic == 0x52535032 and actual == sequence
                assert size + 20 <= remaining
                data = stream.read(size)
                assert len(data) == size
                remaining -= size + 20
                sequence += 1
                yield data
        segment += 1


def journal(directory):
    frames = wal_frames(directory)
    first = next(frames, None)
    if first is None:
        return None, b""
    origin = json.loads(first)
    payload = bytearray()
    for data in frames:
        assert int.from_bytes(data[:8], "big") == origin["start"] + len(payload)
        payload.extend(data[8:])
    return origin, bytes(payload)


@contextlib.contextmanager
def child(*args, **options):
    process = subprocess.Popen(args, **options)
    try:
        yield process
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate(timeout=5)


def read_line(process, label):
    if not select.select([process.stdout], [], [], 10)[0]:
        raise AssertionError(f"timed out waiting for {label}")
    line = process.stdout.readline().strip()
    if not line:
        _, error = process.communicate(timeout=5)
        raise AssertionError(f"{label} exited early: {error}")
    return line


def command(proxy, value):
    proxy.stdin.write(value + "\n")
    proxy.stdin.flush()
    assert read_line(proxy, "proxy") == "applied"


def transfer_base_backup(cli, work, backup, env):
    source = backup / "base.tar"
    state = work / "backup-transfer"
    output = work / "transferred.tar"
    args = [cli, "backup-transfer", "--source", str(source), "--state-dir", str(state),
            "--output", str(output)]
    chunk_size = 1024 * 1024

    for phase in ("backup_before_sync", "backup_after_sync"):
        resume = ["--resume"] if phase == "backup_after_sync" else []
        options = dict(env=dict(env, PG_STREAM_CHAOS_BARRIER=phase), stdin=subprocess.PIPE,
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        with child(*args, *resume, **options) as worker:
            line = read_line(worker, phase)
            assert line == f"barrier={phase}", line
            records = list(wal_frames(state))
            lengths = [len(chunk) for chunk in records[1:]]
            assert lengths == ([] if phase == "backup_before_sync" else [chunk_size, chunk_size])
            assert not output.exists(), "a partial backup was published"
            worker.kill()
            worker.communicate(timeout=5)
            assert worker.returncode == -signal.SIGKILL

    different = work / "different.tar"
    shutil.copyfile(source, different)
    with different.open("r+b") as changed:
        byte = changed.read(1)
        changed.seek(0)
        changed.write(bytes([byte[0] ^ 1]))
    wrong_args = [cli, "backup-transfer", "--source", str(different), "--state-dir", str(state),
                  "--output", str(output), "--resume"]
    rejected = subprocess.run(wrong_args, capture_output=True, text=True, env=env, timeout=30)
    assert rejected.returncode != 0 and "source does not match the journal" in rejected.stderr
    assert not output.exists()
    result = run(*args, "--resume", env=env, seconds=45)
    assert result == f"backup_bytes={source.stat().st_size}"
    assert run(*args, "--resume", env=env, seconds=30) == result
    with source.open("rb") as original, output.open("rb") as transferred:
        assert hashlib.file_digest(original, "sha256").digest() == hashlib.file_digest(
            transferred, "sha256").digest()
    relayed = work / "relayed-base.tar"
    relay_args = [cli, "backup-transfer", "--mode", "relay", "--source", str(source),
                  "--state-dir", str(work / "relay"), "--destination-state-dir", str(work / "destination"),
                  "--output", str(relayed), "--relay-max-bytes", "2097232", "--destination-max-bytes", "2097232"]
    destination = work / "destination"
    for phase, expected_output in (("relay_after_receive", 0), ("relay_after_restore_write", chunk_size)):
        options = dict(env=dict(env, PG_STREAM_CHAOS_BARRIER=phase), stdin=subprocess.PIPE,
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        with child(*relay_args, **options) as worker:
            wait_for_barrier(worker, phase)
            worker.kill()
            worker.communicate(timeout=5)
            assert worker.returncode == -signal.SIGKILL
            received = struct.unpack_from("<Q", (destination / "chunks" / "MANIFEST").read_bytes(), 8)[0]
            restored_position = struct.unpack_from("<Q", (destination / "RESTORE").read_bytes(), 8)[0]
            assert received >= chunk_size and restored_position == 0
            assert relayed.stat().st_size == expected_output
            for spool in (work / "relay", destination):
                assert sum(path.stat().st_size for path in (spool / "chunks").glob("seg-*.wal")) <= 2097232

    assert run(*relay_args, env=env, seconds=90) == result
    assert run(*relay_args, env=env, seconds=45) == result
    with source.open("rb") as original, relayed.open("rb") as transferred:
        assert hashlib.file_digest(original, "sha256").digest() == hashlib.file_digest(
            transferred, "sha256").digest()
    restored = work / "transferred-backup"
    restored.mkdir(mode=0o700)
    run("tar", "-xf", str(relayed), "-C", str(restored), seconds=30)
    shutil.copyfile(backup / "backup_manifest", restored / "backup_manifest")
    run("pg_verifybackup", "--no-parse-wal", str(restored), seconds=30)
    assert not any(len(path.name) == 24 and path.is_file() for path in (restored / "pg_wal").iterdir())
    print(f"Resumed base-backup transfer through both crash barriers; {source.stat().st_size} bytes match")
    print("Resumed relay after both process kills and reused its restore file for PostgreSQL recovery")
    return restored


def stream_base_backup(cli, work, source_port, env, sql):
    target = work / "streamed-backup"
    args = [cli, "backup-stream", "--host", "127.0.0.1", "--port", str(source_port),
            "--user", "postgres", "--output-dir", str(target), "--fast-checkpoint"]
    progress = ("from pg_stat_progress_basebackup b join pg_stat_activity a using (pid) "
                "where a.application_name = 'pg_stream_backup_chaos' and b.backup_streamed > 0")
    slow_env = dict(env, PG_STREAM_BACKUP_SLOW="1", PGAPPNAME="pg_stream_backup_chaos")
    with child(*args, env=slow_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as worker:
        wait_for(lambda: sql("select exists(select 1 " + progress + ")") == "t",
                 "PostgreSQL to stream backup bytes")
        assert not target.exists(), "in-progress backup was published"
        assert sql("select pg_terminate_backend(b.pid) " + progress) == "t"
        _, error = worker.communicate(timeout=15)
        assert worker.returncode != 0 and "pg_basebackup exited" in error, error
        assert not target.exists(), "interrupted backup was published"
    assert not list(work.glob(".pg-stream-base-*")), "staging directory was left behind"

    assert run(*args, env=env, seconds=45) == f"backup_dir={target}"
    assert (target / "backup_manifest").is_file()
    assert (target / "base.tar").stat().st_size > 0
    print("Streamed a base backup after interrupting the first attempt; only the completed archive was published")
    return target


def verify_transactional_migration(cli, work, port, env, sql):
    sql("create database migration_target")
    ddl = ("create schema migration_fixture; "
           "create table migration_fixture.source_rows(id int, payload text)")
    sql(ddl)

    def target_sql(statement):
        return run("psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
                   "-p", str(port), "-U", "postgres", "-d", "migration_target", "-c",
                   statement, env=env)

    target_sql(ddl)
    sql("insert into migration_fixture.source_rows "
        "select n, repeat(md5(n::text), 10) from generate_series(1,360) n")
    conn = f"host=127.0.0.1 port={port} user=postgres password={env['PGPASSWORD']} connect_timeout=3"
    local_state = work / "checkpoint"
    cmd = [cli, "migrate", "--source", conn + " dbname=postgres",
           "--target", conn + " dbname=migration_target", "--schema", "migration_fixture",
           "--shards", "2", "--workers", "1",
           "--checkpoint-dir", str(local_state)]
    args = [*cmd, "--batch-blocks", "2"]
    receipt_count = "select count(*) from _pg_stream.batch_receipts"
    target_count = "select count(*) from migration_fixture.source_rows"

    legacy = work / "legacy-checkpoints"
    (legacy / "migration_fixture" / "source_rows").mkdir(parents=True)
    refused = subprocess.run([*cmd[:-2], "--checkpoint-dir", str(legacy), "--batch-blocks", "2"], env=env, text=True,
                             capture_output=True, timeout=15)
    assert refused.returncode != 0 and "legacy migration checkpoints" in refused.stderr
    assert target_sql(target_count) == "0"

    for phase in ("migration_before_commit", "migration_after_commit"):
        options = dict(env=dict(env, PG_STREAM_CHAOS_BARRIER=phase), stdin=subprocess.PIPE,
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        with child(*args, **options) as worker:
            wait_for_barrier(worker, phase)
            receipts = int(target_sql(receipt_count))
            rows = int(target_sql(target_count))
            if phase == "migration_before_commit":
                assert (receipts, rows) == (0, 0)
            else:
                assert receipts == 1 and 0 < rows < 360
                assert int(target_sql("select sum(row_count) from _pg_stream.batch_receipts")) == rows
            worker.kill()
            worker.communicate(timeout=5)
            assert worker.returncode == -signal.SIGKILL

    changed = subprocess.run([*cmd, "--batch-blocks", "3"], env=env, text=True,
                             capture_output=True, timeout=15)
    assert changed.returncode != 0 and "different source, target layout, or batch plan" in changed.stderr

    # Concurrent resumes exercise the target's unique batch claim.
    options = dict(env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    markers = list(local_state.glob(".pg-stream-*.id"))
    assert len(markers) == 1
    saved_id = markers[0].read_text()
    with child(*args, **options) as first, child(*args, "--migration-id", saved_id, **options) as second:
        for worker in (first, second):
            output, error = worker.communicate(timeout=25)
            assert worker.returncode == 0, (output, error)
            assert "360 rows" in output and "0 failures" in output

    assert list(local_state.iterdir()) == markers, "batch progress escaped the target receipts"
    assert target_sql(target_count) == "360"
    assert target_sql("select sum(row_count) from _pg_stream.batch_receipts") == "360"
    fingerprint = ("select md5(string_agg(id::text || ':' || payload, ',' order by id, payload)) "
                   "from migration_fixture.source_rows")
    assert sql(fingerprint) == target_sql(fingerprint)
    print("Verified live target migration through both commit crash barriers and concurrent resume")


def wait_for_barrier(worker, phase):
    deadline = time.monotonic() + 10
    buffered = b""
    while time.monotonic() < deadline:
        if not select.select([worker.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
            break
        data = os.read(worker.stdout.fileno(), 4096)
        if not data:
            _, error = worker.communicate(timeout=5)
            raise AssertionError(f"{phase} exited early: {error}")
        buffered += data
        if f"barrier={phase}".encode() in buffered.splitlines():
            return
    raise AssertionError(f"timed out waiting for {phase}: {buffered!r}")


def verify_coordinated_backup(cli, work, port, env, sql):
    directory = work / "backup-job"
    slot = "coordinated_backup"
    segment_size = int(sql("select pg_size_bytes(current_setting('wal_segment_size'))"))
    reserved = lsn(sql(f"select lsn from pg_create_physical_replication_slot('{slot}', true)"))
    start = reserved - reserved % segment_size
    args = [cli, "backup-job", "--host", "127.0.0.1", "--port", str(port), "--user", "postgres",
            "--slot", slot, "--start-lsn", format_lsn(start), "--segment-size", str(segment_size),
            "--output-dir", str(directory), "--fast-checkpoint"]
    phase = "backup_job_before_ready"
    options = dict(env=dict(env, PG_STREAM_CHAOS_BARRIER=phase), stdin=subprocess.PIPE,
                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    with child(*args, **options) as worker:
        wait_for_barrier(worker, phase)
        assert not (directory / "ready.json").exists()
        manifest_path = directory / "base" / "backup_manifest"
        manifest_bytes = manifest_path.read_bytes()
        backup_inode = (directory / "base" / "base.tar").stat().st_ino
        assert journal(directory / "wal")[0]["start"] == start
        active = sql(f"select active from pg_replication_slots where slot_name='{slot}'")
        assert active == "t", "WAL capture was not running alongside the backup"
        worker.kill()
        worker.communicate(timeout=5)
        assert worker.returncode == -signal.SIGKILL

    wait_for(lambda: sql(f"select not active from pg_replication_slots where slot_name='{slot}'") == "t",
             "backup WAL slot to be released")
    # Ensure the completed segment is visible to the source walsender.
    sql("select pg_switch_wal()")
    result = run(*args, env=env, seconds=40)
    assert result.startswith("ready_lsn="), result
    assert run(*args, env=env, seconds=15) == result
    assert (directory / "base" / "base.tar").stat().st_ino == backup_inode
    assert manifest_path.read_bytes() == manifest_bytes
    ready = json.loads((directory / "ready.json").read_bytes())
    required = json.loads(manifest_bytes)["WAL-Ranges"][0]
    assert ready["required_start"] == lsn(required["Start-LSN"])
    assert ready["required_end"] == lsn(required["End-LSN"])
    assert ready["archive_start"] <= ready["required_start"] < ready["required_end"] <= ready["archive_end"]
    count = (ready["archive_end"] - ready["archive_start"]) // segment_size
    assert count > 0 and len(list((directory / "archive").iterdir())) == count

    # Use the public restore command to relay, verify, and prepare the complete
    # physical backup bundle, including each required WAL segment.
    extracted = work / "coordinated-restore-data"
    run(cli, "restore", "--source", str(directory), "--target-dir", str(extracted),
        "--spool-dir", str(work / "restore-relay"), "--dest-spool-dir",
        str(work / "restore-destination"), "--min-free-bytes", "0", env=env, seconds=120)
    restored_port = None
    with socket.socket() as bind:
        bind.bind(("127.0.0.1", 0))
        restored_port = bind.getsockname()[1]
    archive = extracted / "resplix-wal-archive"
    with (extracted / "postgresql.auto.conf").open("a") as config:
        config.write("recovery_target_action = 'pause'\n")
    log = work / "coordinated-restore.log"
    def restored_sql(query):
        return run("psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
                   "-p", str(restored_port), "-U", "postgres", "-d", "postgres", "-c",
                   query, env=env)
    try:
        run("pg_ctl", "-D", str(extracted), "-l", str(log), "-t", "10", "-o",
            f"-h 127.0.0.1 -p {restored_port} -k {work}", "start")
        wait_for(lambda: restored_sql("select pg_get_wal_replay_pause_state()") == "paused",
                 "coordinated backup recovery to pause")
        assert restored_sql("select count(*) from migration_fixture.source_rows") == "360"
    except Exception:
        if log.exists():
            print(log.read_text())
        raise
    finally:
        if (extracted / "postmaster.pid").exists():
            run("pg_ctl", "-D", str(extracted), "-m", "immediate", "-t", "10", "stop")
    for path, message in (
        (next((directory / "archive").iterdir()), "differs from the durable journal"),
        (directory / "base" / "base.tar", "do not match their integrity record"),
    ):
        with path.open("r+b") as file:
            original = file.read(1)
            try:
                file.seek(0)
                file.write(bytes([original[0] ^ 1]))
                file.flush()
                refused = subprocess.run(args, env=env, text=True, capture_output=True, timeout=15)
                assert refused.returncode != 0 and message in refused.stderr, refused.stderr
                assert not refused.stdout.startswith("ready_lsn=")
            finally:
                file.seek(0)
                file.write(original)
    assert run(*args, env=env, seconds=15) == result
    print("Rejected same-length corruption in the completed base backup and WAL archive")
    print("Restored the coordinated backup after restarting its WAL capture without recopying the base")



def verify_point_in_time_restore(cli, work, source_data, source_port, env, sql):
    archive = work / "archive"
    state = work / "pitr-capture"
    segment_size = int(sql("select pg_size_bytes(current_setting('wal_segment_size'))"))

    sql("create table pitr_marker(id int primary key)")
    sql("insert into pitr_marker values (1)")
    reserved = lsn(sql("select lsn from pg_create_physical_replication_slot('pitr_capture', true)"))
    start = reserved - reserved % segment_size
    backup = stream_base_backup(cli, work, source_port, env, sql)

    sql("insert into pitr_marker values (2)")
    target = sql("select pg_create_restore_point('pg_stream_pitr')")
    sql("insert into pitr_marker values (3)")
    after = lsn(sql("select pg_current_wal_flush_lsn()"))
    assert lsn(target) < after
    end = (after // segment_size + 1) * segment_size
    sql("select pg_switch_wal()")
    sql("insert into pitr_marker values (4)")
    assert lsn(sql("select pg_current_wal_flush_lsn()")) >= end

    dsn = f"host=127.0.0.1 port={source_port} user=postgres dbname=postgres connect_timeout=3"
    capture = run(cli, "wal-stream", "--source", dsn, "--slot", "pitr_capture",
                  "--state-dir", str(state), "--start-lsn", format_lsn(start),
                  "--until-lsn", format_lsn(end), env=env, seconds=30)
    assert capture == f"durable_lsn={format_lsn(end)}", capture
    export = [cli, "wal-export", "--state-dir", str(state), "--output-dir", str(archive),
              "--segment-size", str(segment_size), "--start-lsn", format_lsn(start)]
    rejected = subprocess.run([*export, "--until-lsn", format_lsn(end + segment_size)],
                              env=env, text=True, capture_output=True, timeout=15)
    assert rejected.returncode != 0 and "outside the durable WAL capture" in rejected.stderr
    assert not archive.exists(), "an incomplete archive was published"
    result = run(*export, "--until-lsn", format_lsn(end), env=env, seconds=30)
    assert result == f"segments_exported={(end - start) // segment_size}", result
    assert len(list(archive.iterdir())) == (end - start) // segment_size

    backup = transfer_base_backup(cli, work, backup, env)

    # The restored server can only obtain segments from the exported archive.
    run("pg_ctl", "-D", str(source_data), "-m", "fast", "-t", "10", "stop")
    (backup / "recovery.signal").touch()
    with (backup / "postgresql.auto.conf").open("a") as config:
        config.write(f"restore_command = 'cp -- {archive}/%f %p'\n"
                     f"recovery_target_lsn = '{target}'\n"
                     "recovery_target_timeline = 'current'\n"
                     "recovery_target_action = 'pause'\n")
    restored_log = work / "restore.log"
    try:
        run("pg_ctl", "-D", str(backup), "-l", str(restored_log), "-t", "10",
            "-o", f"-h 127.0.0.1 -p {source_port} -k {work}", "start")
        wait_for(lambda: sql("select pg_get_wal_replay_pause_state()") == "paused",
                 "PostgreSQL to pause at the recovery target")
        assert sql("select string_agg(id::text, ',' order by id) from pitr_marker") == "1,2"
        assert sql(f"select pg_last_wal_replay_lsn() >= '{target}'::pg_lsn") == "t"
    except Exception:
        if restored_log.exists():
            print(restored_log.read_text())
        raise
    finally:
        if (backup / "postmaster.pid").exists():
            run("pg_ctl", "-D", str(backup), "-m", "immediate", "-t", "10", "stop")
    print(f"Restored PostgreSQL to {target} using the exported WAL; later rows are absent")


def campaign(cli, proxy_bin, work):
    data = work / "data"
    state = work / "capture"
    password = secrets.token_hex(24)
    password_file = work / "password"
    password_file.touch(mode=0o600)
    password_file.write_text(password + "\n")
    run("initdb", "-D", str(data), "--no-locale", "--wal-segsize=1", "-U", "postgres", "--auth-local=trust",
        "--auth-host=scram-sha-256", f"--pwfile={password_file}")
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]

    env = dict(os.environ, PGPASSWORD=password, PGCONNECT_TIMEOUT="3", RUST_LOG="error")
    def sql(statement):
        return run("psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
                   "-p", str(port), "-U", "postgres", "-d", "postgres", "-c", statement, env=env)

    def flushed():
        return lsn(sql("select pg_current_wal_flush_lsn()"))

    def feedback():
        return lsn(sql("select restart_lsn from pg_replication_slots where slot_name = 'capture'"))

    def received(process, position):
        if process.poll() is not None:
            _, error = process.communicate()
            raise AssertionError(f"receiver exited early: {error}")
        acknowledged = feedback()
        durable = durable_end()
        if durable is None:
            return False
        assert acknowledged <= durable, "source feedback advanced past the durable journal"
        return acknowledged >= position and durable >= position

    def durable_end():
        origin, payload = journal(state)
        return origin["start"] + len(payload) if origin else None

    def slot_inactive():
        return sql("select not active from pg_replication_slots where slot_name = 'capture'") == "t"

    def compare_source_wal(start, end, recovered):
        segment_size = int(sql("select pg_size_bytes(current_setting('wal_segment_size'))"))
        position = start
        segments = 0
        while position < end:
            offset = position % segment_size
            size = min(end - position, segment_size - offset)
            # pg_walfile_name at a boundary describes the preceding segment.
            segment = sql(f"select pg_walfile_name('{format_lsn(position + 1)}')")
            with (data / "pg_wal" / segment).open("rb") as source:
                source.seek(offset)
                assert recovered[position - start:position - start + size] == source.read(size)
            segments += 1
            position += size
        assert segments >= 2, "fixture did not cross a PostgreSQL WAL segment boundary"
        return segments

    try:
        run("pg_ctl", "-D", str(data), "-l", str(work / "postgres.log"), "-t", "10",
            "-o", f"-h 127.0.0.1 -p {port} -k {work}", "start")
        sql("create table capture_input (id int primary key)")
        sql("select * from pg_create_physical_replication_slot('capture', true)")
        start = flushed()

        with contextlib.ExitStack() as stack:
            proxy = None
            address = f"127.0.0.1:{port}"
            if proxy_bin:
                proxy = stack.enter_context(child(proxy_bin, address, stdin=subprocess.PIPE,
                                                  stdout=subprocess.PIPE, text=True))
                address = read_line(proxy, "proxy")
            host, proxy_port = address.rsplit(":", 1)
            dsn = f"host={host} port={proxy_port} user=postgres dbname=postgres connect_timeout=3"
            capture = [cli, "wal-stream", "--source", dsn, "--slot", "capture",
                       "--state-dir", str(state)]
            output = dict(env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

            with child(*capture, "--start-lsn", format_lsn(start), **output) as receiver:
                sql("insert into capture_input values (1)")
                first = flushed()
                wait_for(lambda: received(receiver, first), "initial durable feedback")
                if proxy:
                    command(proxy, "down")
                else:
                    assert sql("select pg_terminate_backend(active_pid) from pg_replication_slots "
                               "where slot_name = 'capture' and active") == "t"
                _, error = receiver.communicate(timeout=10)
                assert receiver.returncode != 0, error

            wait_for(slot_inactive, "disconnect to release the physical slot")
            outage_end = durable_end()
            sql("select pg_switch_wal()")
            sql("insert into capture_input values (2)")
            middle = flushed()
            assert outage_end < middle and durable_end() == outage_end
            if proxy:
                command(proxy, "up")

            for event_id, phase in enumerate(("before_sync", "before_feedback"), start=3):
                durable_before = durable_end()
                sql(f"insert into capture_input values ({event_id})")
                options = dict(output, env=dict(env, PG_STREAM_CHAOS_BARRIER=phase),
                               stdin=subprocess.PIPE)
                with child(*capture, "--resume", **options) as receiver:
                    assert read_line(receiver, phase) == f"barrier={phase}"
                    durable = durable_end()
                    if phase == "before_sync":
                        assert durable == durable_before
                    else:
                        assert durable > durable_before
                    assert feedback() <= durable_before, "receiver acknowledged a blocked frame"
                    receiver.kill()
                    receiver.communicate(timeout=5)
                    assert receiver.returncode == -signal.SIGKILL
                wait_for(slot_inactive, "crashed receiver to release the physical slot")

            sql("insert into capture_input values (5)")
            end = flushed()
            result = run(*capture, "--resume", "--until-lsn", format_lsn(end), env=env)
            assert result == f"durable_lsn={format_lsn(end)}", result
            assert feedback() <= end

            origin, recovered = journal(state)
            assert origin["start"] == start and len(recovered) == end - start
            segments = compare_source_wal(start, end, recovered)
            if proxy:
                proxy.stdin.write("quit\n")
                proxy.stdin.flush()
                assert proxy.wait(timeout=5) == 0

        print(f"Verified {end - start} physical WAL bytes across {segments} segments "
              "after disconnect and both crash barriers")
        verify_transactional_migration(cli, work, port, env, sql)
        verify_coordinated_backup(cli, work, port, env, sql)
        verify_point_in_time_restore(cli, work, data, port, env, sql)
    finally:
        if (data / "postmaster.pid").exists():
            run("pg_ctl", "-D", str(data), "-m", "immediate", "-t", "10", "stop")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pg_stream", type=lambda path: str(Path(path).resolve()))
    parser.add_argument("tcp_proxy", nargs="?", type=lambda path: str(Path(path).resolve()))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="pg-stream-chaos-") as work:
        campaign(args.pg_stream, args.tcp_proxy, Path(work))
