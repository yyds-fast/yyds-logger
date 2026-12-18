import logging
import asyncio
import contextlib
from datetime import timedelta
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
import pytest

from yyds_logger import LogHealthChecker, YydsLogger
from yyds_logger.i18n import LANG_MAP
from yyds_logger.profiling import _trace_sync


def test_vendored_global_logger_is_initialized_lazily():
    code = """
import importlib
module = importlib.import_module('yyds_logger.yyds_loguru')
assert module._default_logger is None
module.create_logger(stderr=False, register_atexit=False)
assert module._default_logger is None
assert module.logger is module._default_logger
"""
    subprocess.run([sys.executable, "-c", code], check=True)


def test_cleanup_drains_current_instance(tmp_path):
    logger = YydsLogger("drain", log_dir=str(tmp_path))
    logger.info("drain-marker")
    logger.cleanup()
    assert "drain-marker" in (tmp_path / "drain.log").read_text(encoding="utf-8")


def test_flush_keeps_logger_open_and_close_releases(tmp_path):
    logger = YydsLogger("lifecycle", log_dir=str(tmp_path))
    logger.info("before-flush")
    logger.flush()
    logger.info("after-flush")
    logger.close()
    content = (tmp_path / "lifecycle.log").read_text(encoding="utf-8")
    assert "before-flush" in content
    assert "after-flush" in content


def test_error_records_are_written_only_to_main_file(tmp_path):
    logger = YydsLogger("error-main-file", log_dir=str(tmp_path), enqueue=False)
    try:
        logger.error("error")
    finally:
        logger.cleanup()
    assert "error" in (tmp_path / "error-main-file.log").read_text(encoding="utf-8")
    assert not (tmp_path / "error-main-file_error.log").exists()


def test_dev_environment_enables_diagnostics_by_default(tmp_path):
    logger = YydsLogger("development", log_dir=str(tmp_path), env="dev", enqueue=False)
    try:
        assert logger.env == "dev"
        assert logger.diagnose is True
        assert logger.backtrace is True
    finally:
        logger.cleanup()


def test_invalid_language_and_environment_fail_fast(tmp_path):
    with pytest.raises(ValueError):
        YydsLogger("invalid-language", log_dir=str(tmp_path), language="fr")
    with pytest.raises(ValueError):
        YydsLogger("invalid-env", log_dir=str(tmp_path), env="staging")


def test_invalid_queue_configuration_fails_fast(tmp_path):
    with pytest.raises(TypeError):
        YydsLogger("zero-queue", log_dir=str(tmp_path), queue_size=0)
    with pytest.raises(TypeError):
        YydsLogger("float-queue", log_dir=str(tmp_path), queue_size=1.5)
    with pytest.raises(ValueError):
        YydsLogger("bad-timeout", log_dir=str(tmp_path), queue_timeout="never")
    with pytest.raises(ValueError):
        YydsLogger("bad-queue-backend", log_dir=str(tmp_path), queue_backend="invalid")
    with pytest.raises(ValueError):
        YydsLogger("bad-shutdown-timeout", log_dir=str(tmp_path), shutdown_timeout=0)


def test_async_flush_is_available_inside_event_loop(tmp_path):
    async def scenario():
        logger = YydsLogger("async-flush", log_dir=str(tmp_path))
        try:
            logger.info("async flush marker")
            await logger.flush_async()
        finally:
            logger.cleanup()

    asyncio.run(scenario())
    assert "async flush marker" in (tmp_path / "async-flush.log").read_text(encoding="utf-8")


def test_async_flush_and_close_do_not_block_event_loop(tmp_path):
    async def scenario():
        logger = YydsLogger(
            "async-non-blocking",
            log_dir=str(tmp_path),
            queue_backend="thread",
            console_level="CRITICAL",
            compression=None,
        )
        file_handler = next(
            handler for handler in logger.logger._core.handlers.values()
            if handler._enqueue
        )
        original_write = file_handler._sink.write

        def slow_write(message):
            time.sleep(0.003)
            original_write(message)

        file_handler._sink.write = slow_write
        for index in range(40):
            logger.info("async marker {}", index)

        ticks = 0
        running = True

        async def heartbeat():
            nonlocal ticks
            while running:
                ticks += 1
                await asyncio.sleep(0.005)

        task = asyncio.create_task(heartbeat())
        await asyncio.sleep(0)
        ticks_before_flush = ticks
        await logger.flush_async()
        assert ticks > ticks_before_flush
        await logger.aclose()
        assert logger._cleanup_state == "closed"
        running = False
        await task

    asyncio.run(scenario())


def test_async_flush_waits_for_user_async_sink_without_enqueue(tmp_path):
    received = []

    async def scenario():
        logger = YydsLogger(
            "async-user-sink",
            log_dir=str(tmp_path),
            enqueue=False,
            console_level="CRITICAL",
        )

        async def sink(message):
            await asyncio.sleep(0.01)
            received.append(str(message))

        logger.add(sink, format="{message}")
        logger.info("user async marker")
        await logger.flush_async()
        assert any("user async marker" in message for message in received)
        await logger.aclose()

    asyncio.run(scenario())


def test_async_context_manager_flushes_and_closes(tmp_path):
    async def scenario():
        logger = YydsLogger(
            "async-context",
            log_dir=str(tmp_path),
            console_level="CRITICAL",
        )
        async with logger:
            logger.info("async context marker")
        assert logger._cleanup_state == "closed"

    asyncio.run(scenario())
    assert "async context marker" in (
        tmp_path / "async-context.log"
    ).read_text(encoding="utf-8")


def test_async_close_rejects_new_records_before_drain(tmp_path):
    async def scenario():
        logger = YydsLogger(
            "async-closing-gate",
            log_dir=str(tmp_path),
            enqueue=False,
            console_level="CRITICAL",
        )
        entered = asyncio.Event()
        release = asyncio.Event()

        async def sink(message):
            entered.set()
            await release.wait()

        logger.add(sink, format="{message}")
        logger.info("before-close")
        await entered.wait()

        close_task = asyncio.create_task(logger.aclose())
        while logger._cleanup_state != "closing":
            await asyncio.sleep(0)
        with pytest.raises(RuntimeError):
            logger.info("must-be-rejected")
        release.set()
        await close_task
        assert logger._cleanup_state == "closed"

    asyncio.run(scenario())


def test_concurrent_async_close_waits_for_same_shutdown(tmp_path):
    async def scenario():
        logger = YydsLogger(
            "concurrent-async-close",
            log_dir=str(tmp_path),
            console_level="CRITICAL",
        )
        logger.info("close-once")
        await asyncio.gather(logger.aclose(), logger.aclose())
        assert logger._cleanup_state == "closed"
        assert logger.logger._core.handlers == {}

    asyncio.run(scenario())


def test_async_sink_flush_honors_end_to_end_timeout(tmp_path):
    async def scenario():
        logger = YydsLogger(
            "async-sink-timeout",
            log_dir=str(tmp_path),
            enqueue=False,
            console_level="CRITICAL",
            shutdown_timeout=0.05,
        )

        async def sink(message):
            await asyncio.sleep(5)

        handler_id = logger.add(sink, format="{message}")
        logger.info("slow-async-sink")
        # Keep a strong reference so the cancelled task remains visible to
        # the retry below (this is what Python 3.12 does while the timeout
        # traceback is still alive).
        handler = logger.logger._core.handlers[handler_id]
        retained_task = next(iter(handler._sink._tasks))
        with pytest.raises(TimeoutError):
            await logger.flush_async()
        assert logger._cleanup_state == "open"
        assert retained_task.cancelled()
        await logger.aclose()

    asyncio.run(scenario())


def test_blocked_user_sink_stop_times_out_and_can_be_retried(tmp_path):
    release = threading.Event()

    class BlockingSink:
        def write(self, message):
            return None

        def stop(self):
            release.wait()

    logger = YydsLogger(
        "bounded-user-stop",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="CRITICAL",
        shutdown_timeout=0.05,
    )
    logger.add(BlockingSink(), format="{message}")
    with pytest.raises((RuntimeError, TimeoutError)):
        logger.cleanup()
    assert logger._cleanup_state == "failed"
    release.set()
    logger.cleanup()
    assert logger._cleanup_state == "closed"


def test_flush_timeout_is_bounded_and_retryable(tmp_path, monkeypatch):
    logger = YydsLogger(
        "flush-timeout",
        log_dir=str(tmp_path),
        queue_backend="thread",
        shutdown_timeout=0.1,
        console_level="CRITICAL",
    )
    handler = next(
        item for item in logger.logger._core.handlers.values()
        if item._enqueue
    )
    original_wait = handler._confirmation_event.wait
    monkeypatch.setattr(handler._confirmation_event, "wait", lambda timeout=None: False)
    try:
        with pytest.raises(TimeoutError):
            logger.flush()
    finally:
        monkeypatch.setattr(handler._confirmation_event, "wait", original_wait)
        logger.cleanup()


def test_cleanup_drain_timeout_preserves_managed_state_for_retry(tmp_path, monkeypatch):
    logger = YydsLogger(
        "cleanup-timeout-retry",
        log_dir=str(tmp_path),
        queue_backend="thread",
        shutdown_timeout=0.1,
        console_level="CRITICAL",
    )
    handler = next(
        item for item in logger.logger._core.handlers.values()
        if item._enqueue
    )
    managed_ids = list(logger._handler_ids)
    original_wait = handler._confirmation_event.wait
    monkeypatch.setattr(handler._confirmation_event, "wait", lambda timeout=None: False)

    with pytest.raises(TimeoutError):
        logger.cleanup()

    assert logger._cleanup_state == "failed"
    assert logger._handler_ids == managed_ids

    monkeypatch.setattr(handler._confirmation_event, "wait", original_wait)
    logger.cleanup()
    assert logger._cleanup_state == "closed"


def test_serialized_file_output_is_valid_json(tmp_path):
    logger = YydsLogger(
        "serialized",
        log_dir=str(tmp_path),
        serialize=True,
        enqueue=False,
    )
    try:
        logger.bind(trace_id="trace-1").info("structured message")
    finally:
        logger.cleanup()
    records = [json.loads(line) for line in (tmp_path / "serialized.log").read_text(encoding="utf-8").splitlines()]
    assert records[-1]["record"]["message"] == "structured message"
    assert records[-1]["record"]["extra"]["trace_id"] == "trace-1"
    assert records[-1]["record"]["extra"]["request_id"] == "-"


def test_deferred_thread_writer_formats_json_file(tmp_path):
    logger = YydsLogger(
        "deferred-serialized",
        log_dir=str(tmp_path),
        serialize=True,
        queue_backend="thread",
        defer_format=True,
        console_level="CRITICAL",
        compression=None,
    )
    try:
        file_handler = next(
            item for item in logger.logger._core.handlers.values() if item._enqueue
        )
        assert file_handler._defer_format is True
        logger.bind(trace_id="deferred").info("deferred {}", "message")
        logger.flush()
    finally:
        logger.cleanup()

    records = [
        json.loads(line)
        for line in (tmp_path / "deferred-serialized.log")
        .read_text(encoding="utf-8")
        .splitlines()
    ]
    assert records[-1]["record"]["message"] == "deferred message"
    assert records[-1]["record"]["extra"]["trace_id"] == "deferred"


def test_contextualize_does_not_leak_after_scope(tmp_path):
    logger = YydsLogger("context", log_dir=str(tmp_path),
                        serialize=True, enqueue=False)
    try:
        with logger.contextualize(trace_id="scoped"):
            logger.info("inside")
        logger.info("outside")
    finally:
        logger.cleanup()
    records = [json.loads(line) for line in (tmp_path / "context.log").read_text(encoding="utf-8").splitlines()]
    trace_values = [record["record"]["extra"].get("trace_id") for record in records]
    assert trace_values == ["scoped", None]


def test_reconfigure_and_cleanup_are_idempotent(tmp_path):
    logger = YydsLogger("reconfigure", log_dir=str(tmp_path),
                        enqueue=False, file_level="INFO")
    logger.info("before-reconfigure")
    logger.file_level = "DEBUG"
    logger.configure_logger()
    logger.debug("after-reconfigure")
    logger.cleanup()
    logger.cleanup()
    content = (tmp_path / "reconfigure.log").read_text(encoding="utf-8")
    assert "before-reconfigure" in content
    assert "after-reconfigure" in content


def test_level_gate_considers_independent_sink_levels(tmp_path):
    logger = YydsLogger(
        "independent-levels",
        log_dir=str(tmp_path),
        file_level="DEBUG",
        console_level="CRITICAL",
        enqueue=False,
    )
    try:
        assert logger.is_level_enabled("DEBUG") is True
        assert logger.is_level_enabled("INFO") is True
        assert logger.is_level_enabled("ERROR") is True
    finally:
        logger.cleanup()


def test_default_sinks_do_not_filter_trace_level(tmp_path):
    logger = YydsLogger("unfiltered", log_dir=str(tmp_path), enqueue=False)
    try:
        assert logger.is_level_enabled("TRACE") is True
        logger.log("TRACE", "trace-marker")
    finally:
        logger.cleanup()
    assert "trace-marker" in (tmp_path / "unfiltered.log").read_text(encoding="utf-8")


def test_size_rotation_applies_to_main_file(tmp_path):
    logger = YydsLogger("size-rotation", log_dir=str(tmp_path), enqueue=False)

    try:
        logger.max_size = 20
        logger.configure_logger()
        file_handler = next(
            handler
            for handler in logger.logger._core.handlers.values()
            if hasattr(getattr(handler, "_sink", None), "_rotation_function")
        )
        rotation = file_handler._sink._rotation_function
        assert rotation.keywords["size_limit"] == 20_000_000.0
    finally:
        logger.cleanup()


@pytest.mark.parametrize(
    ("compression", "retained_suffix", "other_suffix"),
    [(None, ".log", ".log.gz"), ("gz", ".log.gz", ".log")],
)
def test_retention_targets_only_matching_archives(
    tmp_path, compression, retained_suffix, other_suffix
):
    logger = YydsLogger(
        "retention",
        log_dir=str(tmp_path),
        retention="1 second",
        compression=compression,
        enqueue=False,
    )
    active = tmp_path / "retention.log"
    matching_archive = tmp_path / ("retention.2000-01-01_00-00-00" + retained_suffix)
    other_archive_type = tmp_path / ("retention.2000-01-01_00-00-01" + other_suffix)
    other_sink_archive = tmp_path / ("retention_other.2000-01-01_00-00-00" + retained_suffix)
    try:
        for path in (matching_archive, other_archive_type, other_sink_archive):
            path.write_text("archive", encoding="utf-8")
            os.utime(path, (time.time() - 10, time.time() - 10))

        logger._archive_retention(str(active))(
            [str(active), str(matching_archive), str(other_archive_type), str(other_sink_archive)]
        )

        assert active.exists()
        assert not matching_archive.exists()
        assert other_archive_type.exists()
        assert other_sink_archive.exists()
    finally:
        logger.cleanup()


def test_cleanup_can_retry_after_failure(tmp_path, monkeypatch):
    logger = YydsLogger("cleanup-retry", log_dir=str(tmp_path),
                        enqueue=False)
    original_remove = logger._remove_handlers
    failed = {"once": False}

    def fail_once(wait=False, strict=False):
        if not failed["once"]:
            failed["once"] = True
            raise RuntimeError("synthetic cleanup failure")
        return original_remove(wait=wait, strict=strict)

    monkeypatch.setattr(logger, "_remove_handlers", fail_once)
    with pytest.raises(RuntimeError):
        logger.cleanup()
    assert logger._cleanup_state == "failed"
    logger.cleanup()
    assert logger._cleanup_state == "closed"


def test_reconfigure_failure_keeps_previous_handlers(tmp_path):
    logger = YydsLogger("reconfigure-rollback", log_dir=str(tmp_path),
                        enqueue=False, file_level="INFO")
    try:
        logger.info("before-failure")
        logger.file_level = "NOT_A_LEVEL"
        with pytest.raises(ValueError):
            logger.configure_logger()
        assert logger.file_level == "INFO"
        logger.info("after-failure")
    finally:
        logger.cleanup()
    content = (tmp_path / "reconfigure-rollback.log").read_text(encoding="utf-8")
    assert "before-failure" in content
    assert "after-failure" in content


def test_hook_conflict_keeps_logger_usable(tmp_path):
    owner = YydsLogger("hook-owner", log_dir=str(tmp_path), enqueue=False)
    logger = YydsLogger(
        "hook-rollback", log_dir=str(tmp_path), enqueue=False,
    )
    try:
        owner.setup_exception_handler()
        with pytest.raises(RuntimeError):
            logger.setup_exception_handler()
        logger.info("still-active-after-hook-conflict")
    finally:
        logger.cleanup()
        owner.cleanup()
    content = (tmp_path / "hook-rollback.log").read_text(encoding="utf-8")
    assert "still-active-after-hook-conflict" in content


def test_closed_logger_rejects_resource_reconfiguration(tmp_path):
    logger = YydsLogger(
        "closed", log_dir=str(tmp_path), enqueue=False,
    )
    logger.cleanup()
    with pytest.raises(RuntimeError):
        logger.configure_logger()
    with pytest.raises(RuntimeError):
        logger.capture_std_logging(names=["closed-stdlib"])


def test_line_profiling_restores_trace_after_exception(tmp_path):
    logger = YydsLogger("profiling", log_dir=str(tmp_path),
                        enqueue=False, console_level="CRITICAL")
    try:
        @logger.time_it(line_by_line=True)
        def failing_function():
            raise ValueError("profile failure")

        @logger.time_it(line_by_line=True)
        def successful_function():
            return 42

        with pytest.raises(ValueError):
            failing_function()
        assert successful_function() == 42
    finally:
        logger.cleanup()


def test_fallback_profilers_can_run_in_independent_threads():
    barrier = threading.Barrier(2)
    results = []
    errors = []

    def profiled():
        barrier.wait(timeout=2)
        return threading.get_ident()

    def worker():
        try:
            result, _, _, _ = _trace_sync(profiled)
            results.append(result)
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=3)

    assert errors == []
    assert len(results) == 2
    assert all(not thread.is_alive() for thread in threads)


def test_fallback_profiler_restores_trace_after_exception():
    previous_trace = sys.gettrace()

    def failing():
        raise ValueError("fallback profile failure")

    with pytest.raises(ValueError):
        _trace_sync(failing)
    assert sys.gettrace() is previous_trace


def test_local_sink_queue_configuration(tmp_path):
    logger = YydsLogger(
        "bounded",
        log_dir=str(tmp_path),
        queue_size=1,
        overflow_policy="drop",
    )
    try:
        for _ in range(50):
            logger.info("burst")
        dropped_before_cleanup = logger.get_queue_dropped()
        logger.cleanup()
        assert logger.get_queue_dropped() == dropped_before_cleanup
        assert (tmp_path / "bounded.log").exists()
    finally:
        logger.cleanup()


def test_queue_status_classifies_block_timeout_drops(tmp_path):
    class SlowSink:
        def write(self, message):
            time.sleep(0.02)

    logger = YydsLogger(
        "queue-reasons",
        log_dir=str(tmp_path),
        queue_size=1,
        overflow_policy="block",
        queue_timeout=0,
        console_level="CRITICAL",
        compression=None,
    )
    logger.add(
        SlowSink(),
        enqueue=True,
        queue_size=1,
        overflow_policy="block",
        queue_timeout=0,
        format="{message}",
    )
    try:
        for index in range(20):
            logger.info("burst {}", index)
        status = logger.get_queue_status()
        assert status["drop_reasons"]["block_timeout"] > 0
        assert status["dropped_messages"] >= status["drop_reasons"]["block_timeout"]
        assert "handlers" in status
    finally:
        logger.cleanup()


def test_multiprocessing_serialization_failure_is_counted(tmp_path):
    stderr = io.StringIO()
    with contextlib.redirect_stderr(stderr):
        logger = YydsLogger(
            "serialization-failure",
            log_dir=str(tmp_path),
            queue_backend="multiprocessing",
            console_level="CRITICAL",
            compression=None,
        )
        try:
            logger.bind(lock=threading.Lock()).info("must-not-be-silent")
            logger.flush()
            status = logger.get_queue_status()
            assert status["dropped_messages"] == 1
            assert status["serialization_errors"] == 1
        finally:
            logger.cleanup()
    assert "cannot pickle" in stderr.getvalue()
    assert "must-not-be-silent" not in (
        tmp_path / "serialization-failure.log"
    ).read_text(encoding="utf-8")


def test_cleanup_removes_handlers_added_through_embedded_logger(tmp_path):
    logger = YydsLogger(
        "managed-close", log_dir=str(tmp_path), enqueue=False,
        console_level="CRITICAL",
    )
    extra_path = tmp_path / "extra.log"
    logger.add(str(extra_path), enqueue=False, format="{message}")
    assert logger.get_health()["logger"]["handler_count"] == 3
    logger.info("before-close")
    logger.cleanup()

    assert logger.logger._core.handlers == {}
    with pytest.raises(RuntimeError):
        logger.info("after-close")
    assert "after-close" not in extra_path.read_text(encoding="utf-8")


def test_queue_status_and_health_include_logger_state(tmp_path):
    logger = YydsLogger(
        "queue-status",
        log_dir=str(tmp_path),
        queue_size=12,
        overflow_policy="drop",
        enqueue=False,
    )
    try:
        queue_status = logger.get_queue_status()
        assert queue_status["enabled"] is False
        assert queue_status["size"] == 12
        assert queue_status["capacity"] == 0
        assert queue_status["depth"] == 0
        assert queue_status["overflow_policy"] == "drop"
        assert queue_status["timeout"] == 1.0
        assert queue_status["backend"] == "thread"
        assert queue_status["shutdown_timeout"] == 30.0
        assert queue_status["dropped_messages"] == 0
        assert queue_status["serialization_errors"] == 0
        assert queue_status["drop_reasons"] == {
            "overflow": 0,
            "block_timeout": 0,
            "serialization": 0,
        }
        health = logger.get_health()
        assert health["logger"]["state"] == "open"
        assert health["logger"]["enqueue"] is False
        assert health["logger"]["queue_backend"] == "thread"
        assert health["logger"]["queue_serialization_errors"] == 0
        assert health["logger"]["handler_count"] == 2
    finally:
        logger.cleanup()


def test_auto_queue_backend_uses_thread_with_or_without_process_isolation(tmp_path):
    normal = YydsLogger("normal-queue", log_dir=str(tmp_path), enqueue=False)
    isolated = YydsLogger(
        "isolated-queue", log_dir=str(tmp_path), process_isolation=True, enqueue=True,
    )
    forced = YydsLogger(
        "forced-queue", log_dir=str(tmp_path), process_isolation=True,
        queue_backend="multiprocessing", enqueue=False,
    )
    try:
        assert normal.get_queue_status()["backend"] == "thread"
        assert isolated.get_queue_status()["backend"] == "thread"
        assert forced.get_queue_status()["backend"] == "multiprocessing"
    finally:
        forced.cleanup()
        isolated.cleanup()
        normal.cleanup()


def test_pid_file_isolation(tmp_path):
    logger = YydsLogger(
        "service",
        log_dir=str(tmp_path),
        process_isolation=True,
        enqueue=False,
    )
    try:
        logger.info("isolated")
    finally:
        logger.cleanup()
    assert (tmp_path / f"service.pid{__import__('os').getpid()}.log").exists()


@pytest.mark.skipif(
    "fork" not in __import__("multiprocessing").get_all_start_methods(),
    reason="PID reinitialization is specific to fork-capable platforms",
)
@pytest.mark.parametrize("enqueue", [False, True])
def test_pid_file_isolation_rebuilds_sinks_after_prefork(tmp_path, enqueue):
    """A logger created by a pre-fork master must not keep its master's PID."""
    import multiprocessing

    logger = YydsLogger(
        "prefork-service",
        log_dir=str(tmp_path),
        process_isolation=True,
        enqueue=enqueue,
        console_level="CRITICAL",
    )
    parent_pid = os.getpid()

    def child_main():
        logger.info("child-only")
        logger.cleanup()

    try:
        logger.info("parent-only")
        process = multiprocessing.get_context("fork").Process(target=child_main)
        process.start()
        child_pid = process.pid
        process.join(timeout=5)
        assert process.exitcode == 0
    finally:
        logger.cleanup()

    parent_file = tmp_path / f"prefork-service.pid{parent_pid}.log"
    child_file = tmp_path / f"prefork-service.pid{child_pid}.log"
    assert "parent-only" in parent_file.read_text(encoding="utf-8")
    assert "child-only" not in parent_file.read_text(encoding="utf-8")
    assert "child-only" in child_file.read_text(encoding="utf-8")


@pytest.mark.skipif(
    "fork" not in __import__("multiprocessing").get_all_start_methods(),
    reason="PID reinitialization is specific to fork-capable platforms",
)
def test_stdlib_capture_uses_rebuilt_engine_after_prefork(tmp_path):
    import multiprocessing

    name = "prefork-stdlib-bridge"
    target = logging.getLogger(name)
    original_handlers = list(target.handlers)
    original_level = target.level
    original_propagate = target.propagate
    logger = YydsLogger(
        "prefork-bridge",
        log_dir=str(tmp_path),
        process_isolation=True,
        enqueue=False,
        console_level="CRITICAL",
    )
    parent_pid = os.getpid()

    def child_main():
        logging.getLogger(name).warning("child-stdlib-only")
        logger.cleanup()

    try:
        logger.capture_std_logging(names=[name], level="WARNING")
        process = multiprocessing.get_context("fork").Process(target=child_main)
        process.start()
        child_pid = process.pid
        process.join(timeout=5)
        assert process.exitcode == 0
    finally:
        logger.cleanup()
        target.handlers = original_handlers
        target.setLevel(original_level)
        target.propagate = original_propagate

    parent_file = tmp_path / f"prefork-bridge.pid{parent_pid}.log"
    assert "child-stdlib-only" not in parent_file.read_text(encoding="utf-8")
    child_file = tmp_path / f"prefork-bridge.pid{child_pid}.log"
    assert "child-stdlib-only" in child_file.read_text(encoding="utf-8")


def test_basic_stats_are_returned(tmp_path):
    logger = YydsLogger("stats", log_dir=str(tmp_path),
                        enable_stats=True, enqueue=False)
    try:
        logger.info("info")
        logger.warning("warning")
        logger.error("error")
        stats = logger.get_stats()
        assert stats["total"] == 3
        assert stats["info"] == 1
        assert stats["warning"] == 1
        assert stats["error"] == 1
        assert stats["error_rate"] == 1 / 3
    finally:
        logger.cleanup()


def test_stats_cover_bound_and_contextualized_loggers(tmp_path):
    logger = YydsLogger("bound-stats", log_dir=str(tmp_path),
                        enable_stats=True, enqueue=False)
    try:
        logger.bind(component="bound").info("bound")
        with logger.contextualize(component="scoped"):
            logger.info("contextualized")
        logger.logger.warning("raw")
        stats = logger.get_stats()
        assert stats["total"] == 3
        assert stats["info"] == 2
        assert stats["warning"] == 1
    finally:
        logger.cleanup()


def test_health_checker_returns_stable_result(tmp_path):
    (tmp_path / "service.log").write_text("health\n", encoding="utf-8")
    result = LogHealthChecker().check_health(str(tmp_path))
    assert result["status"] in {"healthy", "warning"}
    assert result["errors"] == []
    assert result["metrics"]["log_files_count"] == 1
    assert "warnings" in result


def test_health_checker_reports_missing_directory(tmp_path):
    result = LogHealthChecker().check_health(str(tmp_path / "missing"))
    assert result["status"] == "error"
    assert result["errors"]


def test_i18n_has_matching_chinese_and_english_keys():
    assert set(LANG_MAP["zh"]) == set(LANG_MAP["en"])


def test_health_checker_supports_english_messages(tmp_path):
    result = LogHealthChecker(language="en").check_health(str(tmp_path / "missing"))
    assert "does not exist" in result["errors"][0]


def test_process_global_hooks_are_exclusive(tmp_path):
    first = YydsLogger("first", log_dir=str(tmp_path))
    try:
        first.capture_std_logging(names=["hardening-test"], level="WARNING")
        second = YydsLogger("second", log_dir=str(tmp_path))
        try:
            with pytest.raises(RuntimeError):
                second.capture_std_logging(names=["hardening-test"], level="WARNING")
        finally:
            second.cleanup()
    finally:
        first.cleanup()


def test_std_logging_rejects_invalid_or_duplicate_capture(tmp_path):
    logger = YydsLogger("std-validation", log_dir=str(tmp_path))
    try:
        with pytest.raises(ValueError):
            logger.capture_std_logging(level="NOT_A_LEVEL")
        logger.capture_std_logging(names=["std-validation"], level="WARNING")
        with pytest.raises(RuntimeError):
            logger.capture_std_logging(names=["std-validation"], level="WARNING")
    finally:
        logger.cleanup()


def test_std_logging_preserves_existing_handlers_by_default(tmp_path):
    name = "preserve-handlers"
    target = logging.getLogger(name)
    original_handlers = list(target.handlers)
    custom_handler = logging.NullHandler()
    target.addHandler(custom_handler)
    logger = YydsLogger("preserve", log_dir=str(tmp_path))
    try:
        logger.capture_std_logging(names=[name], level="WARNING")
        assert custom_handler in target.handlers
    finally:
        logger.cleanup()
        target.handlers = original_handlers


def test_std_logging_deduplicates_names_and_preserves_runtime_handlers(tmp_path):
    name = "deduplicated-handlers"
    target = logging.getLogger(name)
    original_handlers = list(target.handlers)
    original_level = target.level
    original_propagate = target.propagate
    runtime_handler = logging.NullHandler()
    logger = YydsLogger("deduplicated", log_dir=str(tmp_path))
    try:
        logger.capture_std_logging(names=[name, name], level="WARNING")
        target.addHandler(runtime_handler)
        logger.cleanup()
        assert target.handlers == original_handlers + [runtime_handler]
    finally:
        logger.cleanup()
        target.handlers = original_handlers
        target.setLevel(original_level)
        target.propagate = original_propagate


def test_std_logging_restore_can_retry_after_failure(tmp_path, monkeypatch):
    name = "stdlib-restore-retry"
    target = logging.getLogger(name)
    original_handlers = list(target.handlers)
    original_level = target.level
    original_propagate = target.propagate
    logger = YydsLogger("stdlib-retry", log_dir=str(tmp_path))
    original_set_level = target.setLevel
    failed = {"once": False}

    def fail_once(level):
        if not failed["once"]:
            failed["once"] = True
            raise RuntimeError("synthetic stdlib restore failure")
        return original_set_level(level)

    try:
        logger.capture_std_logging(names=[name], level="WARNING")
        monkeypatch.setattr(target, "setLevel", fail_once)
        with pytest.raises(RuntimeError):
            logger.cleanup()
        assert logger._cleanup_state == "failed"
        logger.cleanup()
        assert logger._cleanup_state == "closed"
        assert target.handlers == original_handlers
        assert target.level == original_level
        assert target.propagate == original_propagate
    finally:
        monkeypatch.setattr(target, "setLevel", original_set_level)
        logger.cleanup()
        target.handlers = original_handlers
        target.setLevel(original_level)
        target.propagate = original_propagate


def test_std_logging_state_is_restored(tmp_path):
    name = "hardening-restore"
    target = logging.getLogger(name)
    original_level = target.level
    logger = YydsLogger("restore", log_dir=str(tmp_path))
    try:
        logger.capture_std_logging(names=[name], level="WARNING")
        assert target.level == logging.WARNING
    finally:
        logger.cleanup()
    assert target.level == original_level


def test_global_hooks_are_restored(tmp_path):
    previous_excepthook = sys.excepthook
    previous_thread_hook = threading.excepthook
    previous_signals = {
        signal.SIGTERM: signal.getsignal(signal.SIGTERM),
        signal.SIGINT: signal.getsignal(signal.SIGINT),
    }
    logger = YydsLogger(
        "hooks",
        log_dir=str(tmp_path),
        enqueue=False,
    )
    try:
        logger.setup_exception_handler()
        logger.setup_signal_handlers()
        assert sys.excepthook is not previous_excepthook
        assert threading.excepthook is not previous_thread_hook
        assert signal.getsignal(signal.SIGTERM) is not previous_signals[signal.SIGTERM]
    finally:
        logger.cleanup()
    assert sys.excepthook is previous_excepthook
    assert threading.excepthook is previous_thread_hook
    assert signal.getsignal(signal.SIGTERM) is previous_signals[signal.SIGTERM]
    assert signal.getsignal(signal.SIGINT) is previous_signals[signal.SIGINT]


def test_signal_handler_notifies_background_cleanup(tmp_path):
    previous_sigterm = signal.getsignal(signal.SIGTERM)
    previous_called = threading.Event()
    cleanup_started = threading.Event()
    release_cleanup = threading.Event()
    cleanup_threads = []

    def application_handler(signum, frame):
        previous_called.set()

    signal.signal(signal.SIGTERM, application_handler)
    logger = YydsLogger(
        "signal-notification",
        log_dir=str(tmp_path),
        console_level="CRITICAL",
    )
    original_cleanup = logger.cleanup

    def blocking_cleanup():
        cleanup_threads.append(threading.current_thread().name)
        cleanup_started.set()
        release_cleanup.wait()
        original_cleanup()

    logger.cleanup = blocking_cleanup
    try:
        logger.setup_signal_handlers()
        installed = signal.getsignal(signal.SIGTERM)
        started = time.monotonic()
        installed(signal.SIGTERM, None)
        assert time.monotonic() - started < 0.1
        assert previous_called.wait(timeout=0.5)
        assert cleanup_started.wait(timeout=0.5)
        assert cleanup_threads == ["yyds-logger-signal-cleanup"]

        release_cleanup.set()
        deadline = time.monotonic() + 1
        while logger._cleanup_state != "closed" and time.monotonic() < deadline:
            time.sleep(0.01)
        assert logger._cleanup_state == "closed"
    finally:
        release_cleanup.set()
        logger.cleanup = original_cleanup
        logger.cleanup()
        signal.signal(signal.SIGTERM, previous_sigterm)


def test_exception_hook_chains_application_hook(tmp_path):
    calls = []
    previous = sys.excepthook

    def application_hook(exc_type, exc_value, exc_traceback):
        calls.append((exc_type, exc_value))

    sys.excepthook = application_hook
    logger = YydsLogger("hook-chain", log_dir=str(tmp_path), enqueue=False)
    try:
        logger.setup_exception_handler()
        installed_hook = sys.excepthook
        logger.configure_logger()
        assert sys.excepthook is installed_hook
        error = ValueError("hook-chain")
        sys.excepthook(ValueError, error, error.__traceback__)
    finally:
        logger.cleanup()
        sys.excepthook = previous
    assert calls == [(ValueError, error)]


def test_log_decorator_reraise_is_independent_from_trace(tmp_path):
    logger = YydsLogger("decorator-reraise", log_dir=str(tmp_path), enqueue=False)

    @logger.log_decorator(trace=False)
    def default_must_reraise():
        raise ValueError("default-reraise")

    @logger.log_decorator(trace=True, reraise=False)
    def may_be_swallowed():
        raise ValueError("swallowed")

    try:
        with pytest.raises(ValueError, match="default-reraise"):
            default_must_reraise()
        assert may_be_swallowed() is None
    finally:
        logger.cleanup()


def test_cleanup_preserves_application_hooks_installed_later(tmp_path):
    previous_excepthook = sys.excepthook
    previous_thread_hook = threading.excepthook
    previous_sigterm = signal.getsignal(signal.SIGTERM)

    def later_thread_hook(args):
        return None

    def later_signal_hook(signum, frame):
        return None

    logger = YydsLogger(
        "later-hooks", log_dir=str(tmp_path),
        enqueue=False,
    )
    try:
        logger.setup_exception_handler()
        logger.setup_signal_handlers()
        threading.excepthook = later_thread_hook
        signal.signal(signal.SIGTERM, later_signal_hook)
        logger.cleanup()
        assert threading.excepthook is later_thread_hook
        assert signal.getsignal(signal.SIGTERM) is later_signal_hook
    finally:
        logger.cleanup()
        sys.excepthook = previous_excepthook
        threading.excepthook = previous_thread_hook
        signal.signal(signal.SIGTERM, previous_sigterm)


def test_same_path_reconfigure_preserves_all_logs_during_rotation(tmp_path):
    logger = YydsLogger(
        "same-path-reconf",
        log_dir=str(tmp_path),
        max_size=1,
        compression=None,
        console_level="CRITICAL",
        file_level="INFO",
        queue_backend="thread",
    )
    try:
        # Lower rotation limit so rotation happens while draining/reconfiguring.
        file_handler = next(
            h for h in logger.logger._core.handlers.values()
            if getattr(getattr(h, "_sink", None), "_size_limit", None) is not None
        )
        file_handler._sink._size_limit = 500
        for index in range(30):
            logger.info("before-reconf-{}", index)
        logger.reconfigure(file_level="DEBUG", max_size=1)
        for index in range(30):
            logger.debug("after-reconf-{}", index)
        logger.flush()
    finally:
        logger.cleanup()

    combined = "\n".join(
        path.read_text(encoding="utf-8")
        for path in sorted(tmp_path.glob("same-path-reconf*.log"))
    )
    for index in range(30):
        assert f"before-reconf-{index}" in combined
        assert f"after-reconf-{index}" in combined


@pytest.mark.skipif(
    "fork" not in __import__("multiprocessing").get_all_start_methods(),
    reason="PID reinitialization is specific to fork-capable platforms",
)
def test_reconfigure_process_isolation_updates_fork_registration(tmp_path):
    import multiprocessing

    logger = YydsLogger(
        "reconf-iso",
        log_dir=str(tmp_path),
        process_isolation=False,
        console_level="CRITICAL",
        compression=None,
    )
    try:
        logger.reconfigure(process_isolation=True)
        parent_pid = os.getpid()

        def child_main():
            logger.info("child-after-reconf")
            logger.cleanup()

        process = multiprocessing.get_context("fork").Process(target=child_main)
        process.start()
        child_pid = process.pid
        process.join(timeout=5)
        assert process.exitcode == 0

        logger.reconfigure(process_isolation=False)
        logger.info("parent-non-isolated")
    finally:
        logger.cleanup()

    assert "child-after-reconf" in (tmp_path / f"reconf-iso.pid{child_pid}.log").read_text(encoding="utf-8")
    assert not (tmp_path / f"reconf-iso.pid{parent_pid}.log").exists() or (
        "child-after-reconf" not in (tmp_path / f"reconf-iso.pid{parent_pid}.log").read_text(encoding="utf-8")
    )
    assert "parent-non-isolated" in (tmp_path / "reconf-iso.log").read_text(encoding="utf-8")


def test_reconfigure_validation_failure_does_not_mutate_config(tmp_path):
    logger = YydsLogger("reconf-atomic", log_dir=str(tmp_path), language="zh", max_size=5)
    try:
        with pytest.raises(ValueError):
            logger.reconfigure(language="en", max_size=-1)
        cfg = logger.config
        assert cfg.language == "zh"
        assert cfg.max_size == 5
    finally:
        logger.cleanup()


def test_flush_timeout_does_not_cause_next_flush_to_return_early(tmp_path):
    written = []
    release_first = threading.Event()
    first_seen = threading.Event()

    def slow_sink(message):
        text = str(message).strip()
        if "first" in text:
            first_seen.set()
            release_first.wait(timeout=2)
        written.append(text)

    logger = YydsLogger(
        "flush-seq",
        log_dir=str(tmp_path),
        console_level="CRITICAL",
        shutdown_timeout=0.05,
        compression=None,
    )
    logger.add(slow_sink, enqueue=True, queue_backend="thread", shutdown_timeout=0.05, format="{message}")
    try:
        logger.info("first")
        assert first_seen.wait(timeout=1)
        logger.info("second")
        with pytest.raises(TimeoutError):
            logger.flush()
        # A stale flush marker from the timed-out flush is still ahead of "third".
        logger.info("third")
        release_first.set()
        logger.reconfigure(shutdown_timeout=2.0)
        for handler in logger.logger._core.handlers.values():
            handler._shutdown_timeout = 2.0
        logger.flush()
        assert any("third" in item for item in written)
    finally:
        release_first.set()
        logger.cleanup()


def test_defer_format_error_with_catch_false_preserves_writer_thread(tmp_path):
    stderr = io.StringIO()
    calls = {"count": 0}

    def flaky_format(record):
        calls["count"] += 1
        if calls["count"] == 1:
            raise RuntimeError("synthetic format error")
        return "{message}\n"

    logger = YydsLogger(
        "defer-catch-false",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="CRITICAL",
        compression=None,
    )
    out_file = tmp_path / "defer_custom.log"
    handler_id = logger.add(
        str(out_file),
        enqueue=True,
        queue_backend="thread",
        defer_format=True,
        catch=False,
        format=flaky_format,
    )
    try:
        with contextlib.redirect_stderr(stderr):
            logger.info("bad-msg")
            logger.info("good-msg")
            logger.flush()
        handler = logger.logger._core.handlers[handler_id]
        assert handler.writer_alive is True
        assert handler.serialization_errors == 1
        assert "good-msg" in out_file.read_text(encoding="utf-8")
    finally:
        logger.cleanup()


def test_retention_ignores_other_prefix_active_and_archive_files(tmp_path):
    logger = YydsLogger(
        "app",
        log_dir=str(tmp_path),
        retention="1 second",
        compression=None,
        enqueue=False,
    )
    active = tmp_path / "app.log"
    own_archive = tmp_path / "app.2000-01-01_00-00-00.log"
    other_active = tmp_path / "app.worker.log"
    other_archive = tmp_path / "app.worker.2000-01-01_00-00-00.log"
    try:
        for p in (own_archive, other_active, other_archive):
            p.write_text("data\n", encoding="utf-8")
            os.utime(p, (time.time() - 10, time.time() - 10))
        logger._archive_retention(str(active))(
            [str(active), str(own_archive), str(other_active), str(other_archive)]
        )
        assert active.exists()
        assert not own_archive.exists()
        assert other_active.exists()
        assert other_archive.exists()
    finally:
        logger.cleanup()


def test_uncleaned_logger_is_gc_collected_and_stops_writer(tmp_path):
    import gc
    import weakref

    logger = YydsLogger("gc-collect", log_dir=str(tmp_path), console_level="CRITICAL", compression=None)
    writer_thread = next(
        h._thread for h in logger.logger._core.handlers.values() if h._enqueue
    )
    logger.info("gc-flushed-message")
    ref = weakref.ref(logger)
    del logger
    gc.collect()
    assert ref() is None
    writer_thread.join(timeout=2)
    assert not writer_thread.is_alive()
    assert "gc-flushed-message" in (tmp_path / "gc-collect.log").read_text(encoding="utf-8")


def test_blocked_queue_timeout_does_not_serialize_stop(tmp_path):
    gate = threading.Event()

    def blocking_sink(message):
        gate.wait(timeout=2)

    logger = YydsLogger(
        "stop-unblocks",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="CRITICAL",
        shutdown_timeout=0.5,
    )
    logger.add(
        blocking_sink,
        enqueue=True,
        queue_backend="thread",
        queue_size=1,
        overflow_policy="block",
        queue_timeout=5.0,
        shutdown_timeout=0.5,
        format="{message}",
    )
    logger.info("fill-worker")
    logger.info("fill-queue")

    def blocked_producer():
        logger.info("blocked")

    threads = [threading.Thread(target=blocked_producer) for _ in range(3)]
    for t in threads:
        t.start()
    time.sleep(0.05)

    started = time.monotonic()
    gate.set()
    logger.cleanup()
    elapsed = time.monotonic() - started
    for t in threads:
        t.join(timeout=2)
    assert elapsed < 1.5
    assert all(not t.is_alive() for t in threads)


def test_level_gate_respects_custom_handlers_and_case(tmp_path):
    captured = []
    logger = YydsLogger(
        "custom-gate",
        log_dir=str(tmp_path),
        console_level="CRITICAL",
        file_level="ERROR",
        enable_stats=True,
        enqueue=False,
    )
    try:
        logger.add(lambda m: captured.append(str(m)), level="DEBUG", format="{message}")
        assert logger.is_level_enabled("DEBUG") is True
        assert logger.is_level_enabled("debug") is True
        assert logger.is_level_enabled("NONEXISTENT") is False

        @logger.time_it
        def work():
            return 1

        work()
        logger.debug("debug-custom")
        stats = logger.get_stats()
        assert stats["total"] == 2
        assert stats["debug"] == 1
        assert stats["info"] == 1
        assert any("debug-custom" in item for item in captured)
    finally:
        logger.cleanup()


def test_signal_handler_ignores_sig_ign_and_allows_custom_handler_logging(tmp_path):
    previous_sigterm = signal.getsignal(signal.SIGTERM)
    try:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        logger_ign = YydsLogger("sig-ign", log_dir=str(tmp_path), enqueue=False, console_level="CRITICAL")
        try:
            logger_ign.setup_signal_handlers()
            installed = signal.getsignal(signal.SIGTERM)
            installed(signal.SIGTERM, None)
            assert logger_ign._cleanup_state == "open"
            logger_ign.info("still-open")
        finally:
            logger_ign.cleanup()

        custom_logged = []

        def custom_handler(signum, frame):
            logger_custom.info("graceful-shutdown-log")
            custom_logged.append(signum)

        signal.signal(signal.SIGTERM, custom_handler)
        logger_custom = YydsLogger("sig-custom", log_dir=str(tmp_path), enqueue=False, console_level="CRITICAL")
        try:
            logger_custom.setup_signal_handlers()
            installed = signal.getsignal(signal.SIGTERM)
            installed(signal.SIGTERM, None)
            deadline = time.monotonic() + 2.0
            while logger_custom._cleanup_state != "closed" and time.monotonic() < deadline:
                time.sleep(0.01)
            assert custom_logged == [signal.SIGTERM]
            assert logger_custom._cleanup_state == "closed"
            assert "graceful-shutdown-log" in (tmp_path / "sig-custom.log").read_text(encoding="utf-8")
        finally:
            logger_custom.cleanup()
    finally:
        signal.signal(signal.SIGTERM, previous_sigterm)


def test_async_sink_with_enqueue_true_schedules_safely(tmp_path):
    received = []

    async def scenario():
        logger = YydsLogger(
            "async-enqueued",
            log_dir=str(tmp_path),
            enqueue=False,
            console_level="CRITICAL",
        )

        async def sink(message):
            await asyncio.sleep(0.005)
            received.append(str(message).strip())

        logger.add(sink, enqueue=True, queue_backend="thread", format="{message}")
        logger.info("hello-enqueued-async")
        await logger.flush_async()
        await logger.aclose()

    asyncio.run(scenario())
    assert received == ["hello-enqueued-async"]


def test_line_profiler_escapes_backslash_tags_and_supports_recursion(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "line_profiler", None)
    logger = YydsLogger("prof-escape", log_dir=str(tmp_path), enqueue=False, console_level="CRITICAL")
    try:
        @logger.time_it(line_by_line=True)
        def recursive_fn(n):
            marker = r"\<red>"
            if n < 1:
                return len(marker)
            return recursive_fn(n - 1)

        assert recursive_fn(2) == len(r"\<red>")
        content = (tmp_path / "prof-escape.log").read_text(encoding="utf-8")
        assert "recursive_fn" in content
    finally:
        logger.cleanup()


def test_stdlib_bridge_early_filter_and_shallow_stack(tmp_path):
    class ExplodingStr:
        def __str__(self):
            raise AssertionError("must not format filtered stdlib record")

    name = "early-filter-bridge"
    target = logging.getLogger(name)
    orig_handlers = list(target.handlers)
    orig_level = target.level
    orig_propagate = target.propagate
    logger = YydsLogger(
        "bridge-opt",
        log_dir=str(tmp_path),
        file_level="WARNING",
        console_level="CRITICAL",
        enqueue=False,
    )
    try:
        logger.capture_std_logging(level="DEBUG", names=[name])
        target.debug("ignored %s", ExplodingStr())
        # Direct shallow emit call (< 6 frames)
        intercept = logger._std_logging_state["handler"]
        record = logging.LogRecord(name, logging.WARNING, __file__, 1, "shallow-warning", (), None)
        intercept.emit(record)
    finally:
        logger.cleanup()
        target.handlers = orig_handlers
        target.setLevel(orig_level)
        target.propagate = orig_propagate

    content = (tmp_path / "bridge-opt.log").read_text(encoding="utf-8")
    assert "shallow-warning" in content


def test_health_checker_counts_tar_archives(tmp_path):
    (tmp_path / "app.2026-01-01.log.tar").write_text("tar", encoding="utf-8")
    result = LogHealthChecker().check_health(str(tmp_path))
    assert result["metrics"]["log_files_count"] == 1


def test_multiprocessing_backend_writes_and_flushes_records(tmp_path):
    logger = YydsLogger(
        "mp-e2e",
        log_dir=str(tmp_path),
        queue_backend="multiprocessing",
        console_level="CRITICAL",
        compression=None,
    )
    try:
        logger.bind(user="alice").info("mp-ok-{}", 42)
        logger.flush()
    finally:
        logger.cleanup()
    content = (tmp_path / "mp-e2e.log").read_text(encoding="utf-8")
    assert "mp-ok-42" in content


def test_async_line_profiler_rejects_concurrent_sibling_tasks_and_allows_recursion(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "line_profiler", None)
    logger = YydsLogger("async-prof", log_dir=str(tmp_path), enqueue=False, console_level="CRITICAL")

    async def scenario():
        @logger.time_it(line_by_line=True)
        async def rec_async(n):
            if n <= 0:
                return 0
            return n + await rec_async(n - 1)

        assert await rec_async(2) == 3

        started = asyncio.Event()
        release = asyncio.Event()

        @logger.time_it(line_by_line=True)
        async def slow_coro():
            started.set()
            await release.wait()
            return "ok"

        t1 = asyncio.create_task(slow_coro())
        await started.wait()
        with pytest.raises(RuntimeError):
            await slow_coro()
        release.set()
        assert await t1 == "ok"

    try:
        asyncio.run(scenario())
    finally:
        logger.cleanup()


@pytest.mark.skipif(
    "fork" not in __import__("multiprocessing").get_all_start_methods(),
    reason="PID reinitialization is specific to fork-capable platforms",
)
def test_prefork_preserves_request_id_var_and_bound_logger(tmp_path):
    import multiprocessing

    logger = YydsLogger(
        "prefork-bound",
        log_dir=str(tmp_path),
        process_isolation=True,
        console_level="CRITICAL",
        compression=None,
    )
    logger.level("PREFORK", no=35)
    bound = logger.bind(component="prebound")
    req_var = logger.request_id_var
    parent_pid = os.getpid()

    def child_main():
        token = req_var.set("child-req-1")
        try:
            bound.log("PREFORK", "from-prebound")
        finally:
            req_var.reset(token)
        logger.cleanup()

    try:
        logger.info("parent-entry")
        process = multiprocessing.get_context("fork").Process(target=child_main)
        process.start()
        child_pid = process.pid
        process.join(timeout=5)
        assert process.exitcode == 0
    finally:
        logger.cleanup()

    parent_text = (tmp_path / f"prefork-bound.pid{parent_pid}.log").read_text(encoding="utf-8")
    child_text = (tmp_path / f"prefork-bound.pid{child_pid}.log").read_text(encoding="utf-8")
    assert "from-prebound" not in parent_text
    assert "from-prebound" in child_text
    assert "ReqID:child-req-1" in child_text


def test_log_decorator_preserves_mixed_case_custom_level(tmp_path):
    logger = YydsLogger(
        "mixed-level",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="CRITICAL",
        compression=None,
    )
    logger.level("AuditLog", no=35)

    @logger.log_decorator(level="AuditLog", trace=False, reraise=False)
    def explode():
        raise ValueError("audit-boom")

    try:
        assert explode() is None
    finally:
        logger.cleanup()

    content = (tmp_path / "mixed-level.log").read_text(encoding="utf-8")
    assert "AuditLog" in content
    assert "audit-boom" in content


def test_capture_std_logging_accepts_int_level(tmp_path):
    name = "int-level-bridge"
    target = logging.getLogger(name)
    orig_handlers = list(target.handlers)
    orig_level = target.level
    orig_propagate = target.propagate
    logger = YydsLogger("std-int", log_dir=str(tmp_path), enqueue=False, console_level="CRITICAL")
    try:
        logger.capture_std_logging(level=logging.WARNING, names=[name])
        target.info("ignored-info")
        target.warning("captured-warning")
    finally:
        logger.cleanup()
        target.handlers = orig_handlers
        target.setLevel(orig_level)
        target.propagate = orig_propagate

    content = (tmp_path / "std-int.log").read_text(encoding="utf-8")
    assert "captured-warning" in content
    assert "ignored-info" not in content


def test_reconfigure_invalid_retention_or_format_keeps_attributes_untouched(tmp_path):
    logger = YydsLogger("reconf-validate", log_dir=str(tmp_path), language="zh", enqueue=False)
    try:
        with pytest.raises(ValueError):
            logger.reconfigure(language="en", retention="not-a-duration")
        assert logger.config.language == "zh"

        with pytest.raises(ValueError):
            logger.reconfigure(language="en", custom_format="<red>unclosed")
        assert logger.config.language == "zh"
    finally:
        logger.cleanup()


def test_aclose_timeout_retry_waits_for_previous_worker_cleanly(tmp_path):
    release = threading.Event()

    class BlockingSink:
        def write(self, message):
            return None

        def stop(self):
            release.wait()

    async def scenario():
        logger = YydsLogger(
            "aclose-retry",
            log_dir=str(tmp_path),
            enqueue=False,
            console_level="CRITICAL",
            shutdown_timeout=0.05,
        )
        logger.add(BlockingSink(), format="{message}")
        with pytest.raises((RuntimeError, TimeoutError)):
            await logger.aclose()
        assert logger._cleanup_state == "failed"
        release.set()
        await logger.aclose()
        assert logger._cleanup_state == "closed"

    asyncio.run(scenario())


@pytest.mark.skipif(
    "fork" not in __import__("multiprocessing").get_all_start_methods(),
    reason="Fork queue recovery is specific to fork-capable platforms",
)
def test_default_thread_queue_fork_logs_and_cleans_up_without_timeout(tmp_path):
    import multiprocessing

    logger = YydsLogger(
        "fork-default-thread",
        log_dir=str(tmp_path),
        process_isolation=False,
        enqueue=True,
        queue_backend="thread",
        console_level="CRITICAL",
        compression=None,
        shutdown_timeout=0.3,
    )

    def idle_child():
        logger.cleanup()

    def active_child():
        logger.info("from-active-child")
        logger.flush()
        logger.cleanup()

    try:
        logger.info("from-parent")
        ctx = multiprocessing.get_context("fork")

        p_idle = ctx.Process(target=idle_child)
        p_idle.start()
        p_idle.join(timeout=5)
        assert p_idle.exitcode == 0

        p_active = ctx.Process(target=active_child)
        p_active.start()
        p_active.join(timeout=5)
        assert p_active.exitcode == 0
    finally:
        logger.cleanup()

    content = (tmp_path / "fork-default-thread.log").read_text(encoding="utf-8")
    assert "from-parent" in content
    assert "from-active-child" in content


def test_reset_after_fork_fallback_keeps_stderr_usable_and_child_pid(tmp_path, monkeypatch):
    logger = YydsLogger(
        "fork-fallback",
        log_dir=str(tmp_path),
        process_isolation=True,
        enqueue=False,
        console_level="CRITICAL",
        compression=None,
    )
    stderr_buf = io.StringIO()
    try:
        logger._last_good_config["_process_file_name"] = "fork-fallback.pid999999"

        def fail_dir():
            raise OSError("read-only filesystem")

        monkeypatch.setattr(logger, "_ensure_log_directory", fail_dir)
        with contextlib.redirect_stderr(stderr_buf):
            logger._reset_after_fork()
            assert logger._process_file_name == f"fork-fallback.pid{os.getpid()}"
            assert logger._cleanup_state == "open"
            logger.error("stderr-fallback-after-fork")
    finally:
        logger.cleanup()

    assert "stderr-fallback-after-fork" in stderr_buf.getvalue()


def test_retention_and_file_name_validation_reject_invalid_boundaries(tmp_path):
    for bad_name in (".", "..", "a/b", "a\\b", "bad\x00name"):
        with pytest.raises(ValueError):
            YydsLogger(bad_name, log_dir=str(tmp_path), enqueue=False)

    for bad_retention in ("0s", "0 days", "-7 days", "1e100 days"):
        with pytest.raises(ValueError):
            YydsLogger("ret-check", log_dir=str(tmp_path), retention=bad_retention, enqueue=False)


def test_level_gating_when_all_handlers_removed_and_case_insensitive_sink_levels(tmp_path):
    logger = YydsLogger(
        "level-check",
        log_dir=str(tmp_path),
        console_level="warning",
        file_level=logging.INFO,
        enqueue=False,
        compression=None,
    )
    try:
        assert logger.is_level_enabled("INFO") is True
        assert logger.is_level_enabled("DEBUG") is False
        assert logger.is_level_enabled("LATE_CUSTOM") is False

        logger.level("LATE_CUSTOM", no=25)
        assert logger.is_level_enabled("LATE_CUSTOM") is True

        logger.reconfigure(console_level="error", file_level=logging.WARNING)
        assert logger.is_level_enabled("INFO") is False
        assert logger.is_level_enabled("WARNING") is True

        logger.remove()
        assert logger.is_level_enabled("CRITICAL") is False
    finally:
        logger.cleanup()


def test_handler_pickle_state_clears_owner_process_pid_and_sync_flush_skips_asyncio_run(
    tmp_path, monkeypatch
):
    logger = YydsLogger(
        "pickle-and-flush",
        log_dir=str(tmp_path),
        enqueue=True,
        queue_backend="thread",
        console_level="CRITICAL",
        compression=None,
    )
    try:
        file_handler = next(h for h in logger.logger._core.handlers.values() if h._enqueue)
        state = file_handler.__getstate__()
        assert state["_owner_process_pid"] is None
        assert "_owner_process" not in state

        def forbid_asyncio_run(*args, **kwargs):
            raise AssertionError("asyncio.run should not be called when there are no async tasks")

        monkeypatch.setattr(asyncio, "run", forbid_asyncio_run)
        logger.info("fast-flush-record")
        logger.flush()
    finally:
        logger.cleanup()

    assert "fast-flush-record" in (tmp_path / "pickle-and-flush.log").read_text(encoding="utf-8")


def test_windows_ctime_and_colorama_work_without_optional_packages(tmp_path, monkeypatch):
    from yyds_logger.yyds_loguru import _colorama, _ctime_functions

    monkeypatch.setitem(sys.modules, "win32_setctime", None)
    monkeypatch.setitem(sys.modules, "colorama", None)
    monkeypatch.setitem(sys.modules, "colorama.win32", None)
    monkeypatch.setitem(sys.modules, "colorama.winterm", None)
    monkeypatch.setattr(os, "name", "nt")

    get_ct, set_ct = _ctime_functions.load_ctime_functions()
    sample = tmp_path / "win.txt"
    sample.write_text("ok", encoding="utf-8")
    assert isinstance(get_ct(str(sample)), float)
    set_ct(str(sample), time.time())

    class FakeTTY:
        def isatty(self):
            return True

        def fileno(self):
            raise OSError("no console handle")

    fake_stdout = FakeTTY()
    monkeypatch.setattr(sys, "__stdout__", fake_stdout)
    monkeypatch.delenv("TERM", raising=False)
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.delenv("PYCHARM_HOSTED", raising=False)

    assert _colorama.should_colorize(fake_stdout) is False
    assert _colorama.should_wrap(fake_stdout) is False
    assert _colorama.wrap(fake_stdout) is fake_stdout


def test_getattr_delegates_with_zero_extra_depth_and_closed_hasattr_is_safe(tmp_path):
    logger = YydsLogger(
        "getattr-depth",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="CRITICAL",
        compression=None,
    )
    patched = logger.patch(lambda record: None)
    patched.info("patched-msg")
    with logger.catch():
        raise ZeroDivisionError("caught-div")
    logger.cleanup()

    assert hasattr(logger, "nonexistent_attribute_xyz") is False
    assert getattr(logger, "nonexistent_attribute_xyz", "fallback") == "fallback"
    assert hasattr(logger, "add") is True
    with pytest.raises(RuntimeError):
        logger.add(lambda m: None)

    content = (tmp_path / "getattr-depth.log").read_text(encoding="utf-8")
    assert "test_hardening.py:" in content
    assert "<unknown>:0" not in content
    assert "patched-msg" in content
    assert "caught-div" in content


@pytest.mark.parametrize("disable_line_profiler", [False, True])
def test_stacked_decorators_and_lambda_line_profiling_and_partial_callables(
    tmp_path, monkeypatch, disable_line_profiler
):
    import functools

    if disable_line_profiler:
        monkeypatch.setitem(sys.modules, "line_profiler", None)

    mod_path = tmp_path / "prof_sample_mod.py"
    mod_path.write_text(
        "def make_callables(logger):\n"
        "    @logger.time_it(line_by_line=True)\n"
        "    @logger.log_decorator()\n"
        "    def stacked(x):\n"
        "        y = x + 10\n"
        "        return y * 2\n"
        "    lam = logger.time_it(lambda z: z + 5, line_by_line=True)\n"
        "    return stacked, lam\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    import importlib

    prof_mod = importlib.import_module("prof_sample_mod")
    importlib.reload(prof_mod)

    logger = YydsLogger(
        f"prof-stack-{disable_line_profiler}",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="CRITICAL",
        compression=None,
    )
    try:
        stacked_fn, lam_fn = prof_mod.make_callables(logger)
        assert stacked_fn(3) == 26
        assert lam_fn(4) == 9

        part_fn = functools.partial(lambda a, b: a + b, 10)
        assert logger.log_decorator()(part_fn)(5) == 15
        assert logger.time_it(part_fn)(7) == 17
    finally:
        logger.cleanup()

    content = (tmp_path / f"prof-stack-{disable_line_profiler}.log").read_text(encoding="utf-8")
    assert "y = x + 10" in content
    assert "|        1 |" in content
    assert "<lambda>" in content


def test_gc_restores_stdlib_logging_and_releases_exception_and_signal_hooks(tmp_path):
    import gc
    import signal

    prev_exc = sys.excepthook
    prev_thr = threading.excepthook
    prev_sigterm = signal.getsignal(signal.SIGTERM)
    prev_sigint = signal.getsignal(signal.SIGINT)

    stream = io.StringIO()
    root = logging.getLogger()
    root_handler = logging.StreamHandler(stream)
    orig_root_level = root.level
    root.addHandler(root_handler)
    root.setLevel(logging.INFO)

    svc_name = "gc.ephemeral.service"
    svc_logger = logging.getLogger(svc_name)
    orig_svc_handlers = list(svc_logger.handlers)
    orig_svc_level = svc_logger.level
    orig_svc_prop = svc_logger.propagate

    try:
        def create_and_abandon():
            ephemeral = YydsLogger(
                "ephemeral-gc",
                log_dir=str(tmp_path),
                console_level="CRITICAL",
                compression=None,
            )
            ephemeral.capture_std_logging(names=[svc_name], level="INFO")
            ephemeral.setup_exception_handler()
            ephemeral.setup_signal_handlers()
            svc_logger.info("captured-in-ephemeral")

        create_and_abandon()
        gc.collect()

        assert sys.excepthook is prev_exc
        assert threading.excepthook is prev_thr
        assert signal.getsignal(signal.SIGTERM) is prev_sigterm
        assert signal.getsignal(signal.SIGINT) is prev_sigint
        assert svc_logger.propagate is True
        assert all(type(h).__name__ != "_InterceptHandler" for h in svc_logger.handlers)

        svc_logger.info("restored-after-gc")
        assert "restored-after-gc" in stream.getvalue()
        assert "captured-in-ephemeral" in (tmp_path / "ephemeral-gc.log").read_text(encoding="utf-8")

        successor = YydsLogger(
            "successor",
            log_dir=str(tmp_path),
            enqueue=False,
            console_level="CRITICAL",
            compression=None,
        )
        try:
            successor.setup_exception_handler()
            successor.setup_signal_handlers()
            successor.capture_std_logging(names=[svc_name], level="INFO")
        finally:
            successor.cleanup()
    finally:
        root.removeHandler(root_handler)
        root.setLevel(orig_root_level)
        svc_logger.handlers = orig_svc_handlers
        svc_logger.setLevel(orig_svc_level)
        svc_logger.propagate = orig_svc_prop
        sys.excepthook = prev_exc
        threading.excepthook = prev_thr
        signal.signal(signal.SIGTERM, prev_sigterm)
        signal.signal(signal.SIGINT, prev_sigint)


def test_rotation_preserves_current_record_when_compression_fails(tmp_path):
    import functools
    from yyds_logger.yyds_loguru._file_sink import Compression, FileSink

    stderr_buf = io.StringIO()
    logger = YydsLogger(
        "rot-resilient",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="CRITICAL",
        compression="gz",
    )
    try:
        file_handler = next(
            h for h in logger.logger._core.handlers.values() if isinstance(h._sink, FileSink)
        )
        file_handler._sink._size_limit = 80

        def broken_compress(path_in, path_out):
            with open(path_out, "wb") as f:
                f.write(b"partial-corrupt")
            raise OSError("simulated disk full during gzip")

        file_handler._sink._compression_function = functools.partial(
            Compression.compression, ext=".gz", compress_function=broken_compress
        )

        with contextlib.redirect_stderr(stderr_buf):
            logger.info("first-record-" + "x" * 60)
            logger.info("second-record-survives-rotation")
    finally:
        logger.cleanup()

    active_content = (tmp_path / "rot-resilient.log").read_text(encoding="utf-8")
    assert "second-record-survives-rotation" in active_content
    gz_files = list(tmp_path.glob("*.gz"))
    assert gz_files == []


def test_async_sink_enqueue_complete_fast_and_strong_task_retention(tmp_path):
    import gc

    async def scenario():
        logger = YydsLogger(
            "async-sink-enqueue",
            log_dir=str(tmp_path),
            console_level="OFF",
            compression=None,
        )
        received = []
        gate = asyncio.Event()
        loop = asyncio.get_running_loop()

        async def fast_sink(msg):
            await asyncio.sleep(0.005)
            received.append(str(msg).strip())

        async def gated_sink(msg):
            await gate.wait()
            received.append("gated:" + str(msg).strip())

        try:
            fast_id = logger.logger.add(
                fast_sink,
                format="{message}",
                enqueue=True,
                loop=loop,
            )
            start = time.monotonic()
            for idx in range(10):
                logger.info(f"enqueued-{idx}")
            await logger.flush_async()
            elapsed = time.monotonic() - start
            assert elapsed < 0.8
            assert len(received) == 10
            logger.logger.remove(fast_id)

            gated_id = logger.logger.add(gated_sink, format="{message}", enqueue=False)
            gated_handler = logger.logger._core.handlers[gated_id]
            logger.info("hold-in-flight")
            await asyncio.sleep(0)
            gc.collect()
            assert len(gated_handler._sink._tasks) == 1
            gate.set()
            await logger.flush_async()
            assert "gated:hold-in-flight" in received
            assert len(gated_handler._sink._tasks) == 0
        finally:
            await logger.aclose()

    asyncio.run(scenario())


def test_defer_format_captures_exact_exception_locals_and_drops_live_frames(tmp_path):
    import gc
    import types
    import weakref
    from yyds_logger.yyds_loguru._file_sink import FileSink

    class FramePayload:
        pass

    logger = YydsLogger(
        "defer-exc",
        log_dir=str(tmp_path),
        env="dev",
        enqueue=True,
        defer_format=True,
        serialize=True,
        console_level="OFF",
        compression=None,
    )
    try:
        file_handler = next(
            h for h in logger.logger._core.handlers.values() if isinstance(h._sink, FileSink)
        )
        writer_gate = threading.Event()
        orig_write = file_handler._sink.write

        def paused_write(msg):
            writer_gate.wait(timeout=2.0)
            return orig_write(msg)

        file_handler._sink.write = paused_write
        # Block the writer thread on a warm-up record so the subsequent
        # DeferredMessage stays queued while we inspect frame retention.
        logger.info("warmup-pause")
        time.sleep(0.03)

        payload_ref = None

        def trigger_in_loop():
            nonlocal payload_ref
            for item_id in range(5):
                if item_id == 0:
                    local_payload = FramePayload()
                    payload_ref = weakref.ref(local_payload)
                    try:
                        _ = 1 / item_id
                    except ZeroDivisionError:
                        logger.exception("loop-failure")
                    del local_payload

        trigger_in_loop()
        gc.collect()
        assert payload_ref is not None
        assert payload_ref() is None

        queued_items = list(file_handler._queue._deque)
        deferred_items = [
            item for item in queued_items if hasattr(item, "preformatted_exception")
        ]
        assert len(deferred_items) == 1
        exc_rec = deferred_items[0].record["exception"]
        assert exc_rec is not None
        assert not isinstance(exc_rec.traceback, types.TracebackType)
        assert exc_rec.traceback is True

        writer_gate.set()
        logger.flush()
    finally:
        logger.cleanup()

    lines = [
        json.loads(line)
        for line in (tmp_path / "defer-exc.log").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    err_entry = next(item for item in lines if item["record"]["message"] == "loop-failure")
    assert err_entry["record"]["exception"]["type"] == "ZeroDivisionError"
    assert "division by zero" in err_entry["record"]["exception"]["value"]
    assert err_entry["record"]["exception"]["traceback"] is True
    assert "_ = 1 / item_id" in err_entry["text"]
    assert "└ 0" in err_entry["text"]
    assert "└ 4" not in err_entry["text"]


def test_serialize_handles_unprintable_exception_and_extra_objects(tmp_path):
    class BadStrError(Exception):
        def __str__(self):
            raise RuntimeError("broken exception __str__")

    class BadStrObj:
        def __str__(self):
            raise RuntimeError("broken object __str__")

    logger = YydsLogger(
        "unprintable-json",
        log_dir=str(tmp_path),
        enqueue=False,
        serialize=True,
        console_level="OFF",
        compression=None,
    )
    try:
        err = BadStrError("hidden")
        with contextlib.redirect_stderr(io.StringIO()):
            logger.bind(bad_obj=BadStrObj()).opt(exception=err).error("unprintable-check")
    finally:
        logger.cleanup()

    raw = (tmp_path / "unprintable-json.log").read_text(encoding="utf-8").strip()
    parsed = json.loads(raw)
    assert parsed["record"]["message"] == "unprintable-check"
    assert parsed["record"]["exception"]["type"] == "BadStrError"
    assert "<unprintable BadStrError object>" in parsed["record"]["exception"]["value"]
    assert "<unprintable BadStrObj object>" in parsed["record"]["extra"]["bad_obj"]


def test_health_and_metrics_track_sink_errors_and_sync_format_drops_across_reconfigure(tmp_path):
    logger = YydsLogger(
        "health-metrics",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="OFF",
        language="en",
        compression=None,
    )
    try:
        def bad_formatter(record):
            raise KeyError("boom_dynamic_format")

        bad_fmt_id = logger.logger.add(
            lambda m: None,
            format=bad_formatter,
            enqueue=False,
            catch=True,
        )
        with contextlib.redirect_stderr(io.StringIO()):
            logger.info("triggers-sync-format-error")
        assert logger.get_queue_dropped() >= 1
        assert logger.get_queue_serialization_errors() >= 1
        assert logger.get_queue_status()["drop_reasons"]["serialization"] >= 1
        logger.logger.remove(bad_fmt_id)

        def broken_sink(msg):
            raise OSError("disk I/O write failure")

        broken_id = logger.logger.add(broken_sink, enqueue=False, catch=True)
        with contextlib.redirect_stderr(io.StringIO()):
            logger.error("triggers-sink-error")
        assert logger.get_sink_errors() == 1
        health_warn = logger.get_health()
        assert health_warn["status"] == "warning"
        assert any("sink write errors: 1" in w for w in health_warn["warnings"])

        logger.logger.remove(broken_id)
        logger.reconfigure(enqueue=True, file_level="DEBUG")
        file_handler = logger.logger._core.handlers[logger._handler_ids[-1]]
        file_handler._sink_errors = 2
        assert logger.get_sink_errors() == 2
        logger.reconfigure(file_level="INFO")
        assert logger.get_sink_errors() == 2
        health_after_reconfig = logger.get_health()
        assert health_after_reconfig["status"] == "warning"

        # Simulate dead writer thread on active enqueued handler -> critical health.
        active_qh = logger._queue_handlers()[0]
        orig_thread = active_qh._thread
        active_qh._thread = None
        try:
            health_crit = logger.get_health()
            assert health_crit["status"] == "critical"
            assert any("writer is not alive" in e for e in health_crit["errors"])
        finally:
            active_qh._thread = orig_thread
    finally:
        logger.cleanup()


def test_console_level_off_or_false_skips_console_handler_and_validates_strictly(tmp_path):
    from yyds_logger.yyds_loguru._colorizer import ColoringMessage

    cm = ColoringMessage("hello")
    assert not hasattr(cm, "__dict__")

    stderr_buf = io.StringIO()
    with contextlib.redirect_stderr(stderr_buf):
        logger = YydsLogger(
            "headless-console",
            log_dir=str(tmp_path),
            enqueue=False,
            console_level="off",
            compression=None,
        )
        try:
            assert len(logger._handler_ids) == 1
            logger.error("only-in-file")
            assert stderr_buf.getvalue() == ""

            logger.reconfigure(console_level="INFO")
            assert len(logger._handler_ids) == 2

            logger.reconfigure(console_level=False)
            assert len(logger._handler_ids) == 1

            with pytest.raises(ValueError):
                logger.reconfigure(console_level=True)
            with pytest.raises(ValueError):
                logger.reconfigure(file_level="OFF")
            with pytest.raises(ValueError):
                logger.reconfigure(file_level=False)
        finally:
            logger.cleanup()

    assert "only-in-file" in (tmp_path / "headless-console.log").read_text(encoding="utf-8")


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork only")
def test_fork_and_multiprocessing_child_get_health_does_not_false_alarm(tmp_path):
    import pickle

    lg_thread = YydsLogger(
        "fork-health-thread",
        log_dir=str(tmp_path),
        console_level="OFF",
        language="en",
        compression=None,
    )
    lg_mp = YydsLogger(
        "fork-health-mp",
        log_dir=str(tmp_path),
        enqueue=True,
        queue_backend="multiprocessing",
        console_level="OFF",
        language="en",
        compression=None,
    )
    try:
        with pytest.raises(TypeError, match="queue_backend='multiprocessing'"):
            pickle.dumps(lg_thread.logger)

        r_fd, w_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(r_fd)
            h_before = lg_thread.get_health()
            lg_thread.info("wake-child-writer")
            lg_thread.flush()
            h_after = lg_thread.get_health()
            h_mp = lg_mp.get_health()
            payload = json.dumps(
                {
                    "before": h_before["status"],
                    "before_errors": h_before["errors"],
                    "after": h_after["status"],
                    "mp": h_mp["status"],
                    "mp_errors": h_mp["errors"],
                }
            ).encode("utf-8")
            os.write(w_fd, payload)
            os.close(w_fd)
            os._exit(0)

        os.close(w_fd)
        raw = os.read(r_fd, 8192)
        os.close(r_fd)
        _, wait_status = os.waitpid(pid, 0)
        assert wait_status == 0
        report = json.loads(raw.decode("utf-8"))
        assert report["before"] == "healthy", report
        assert report["after"] == "healthy", report
        assert report["mp"] == "healthy", report
    finally:
        lg_mp.cleanup()
        lg_thread.cleanup()


def test_log_decorator_and_log_method_normalize_levels_and_survive_unprintable_errors(tmp_path):
    class UnprintableBoom(Exception):
        def __str__(self):
            raise RuntimeError("broken __str__")

    logger = YydsLogger(
        "decorator-levels",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="OFF",
        language="en",
        compression=None,
    )
    try:
        logger.log("info", "lowercase-info-works")
        logger.log(" warning ", "padded-warning-works")
        with pytest.raises(TypeError):
            logger.log(True, "bool-rejected")  # type: ignore[arg-type]

        @logger.log_decorator(level=logging.WARNING, reraise=False, trace=False)
        def fail_int():
            raise ValueError("int-level-boom")

        @logger.log_decorator(level=" warning ", reraise=False, trace=False)
        def fail_padded():
            raise UnprintableBoom("hidden")

        fail_int()
        fail_padded()
    finally:
        logger.cleanup()

    content = (tmp_path / "decorator-levels.log").read_text(encoding="utf-8")
    assert "INFO     |" in content and "lowercase-info-works" in content
    assert "padded-warning-works" in content
    assert "WARNING  |" in content and "int-level-boom" in content
    assert "<unprintable UnprintableBoom object>" in content
    assert "Error occurred while logging exception" not in content


def test_stdlib_bridge_honors_stacklevel_and_replayed_log_records(tmp_path):
    logger = YydsLogger(
        "stdlib-stacklevel",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="OFF",
        compression=None,
    )
    svc_name = f"stdlib.stacklevel.{id(tmp_path)}"
    std_logger = logging.getLogger(svc_name)
    try:
        logger.capture_std_logging(names=[svc_name], level="INFO")

        def wrapper_helper(msg):
            std_logger.warning(msg, stacklevel=2)

        expected_caller_line = None

        def real_caller():
            nonlocal expected_caller_line
            expected_caller_line = inspect.currentframe().f_lineno + 1
            wrapper_helper("stacklevel-two-msg")

        import inspect
        real_caller()

        replayed = logging.makeLogRecord(
            {
                "name": svc_name,
                "levelno": logging.ERROR,
                "levelname": "ERROR",
                "pathname": "/srv/remote_worker/job.py",
                "filename": "job.py",
                "module": "job",
                "lineno": 777,
                "funcName": "run_job",
                "msg": "replayed-from-queue-listener",
                "args": (),
            }
        )
        std_logger.handle(replayed)
    finally:
        logger.cleanup()

    content = (tmp_path / "stdlib-stacklevel.log").read_text(encoding="utf-8")
    assert f"test_hardening.py:{expected_caller_line}" in content
    assert "job.py:777" in content
    assert "replayed-from-queue-listener" in content


def test_exception_formatter_tuple_none_value_and_12h_parse_time(tmp_path):
    import datetime as dt
    from yyds_logger.yyds_loguru._string_parsers import parse_time

    assert parse_time("10:30 PM") == dt.time(22, 30)
    assert parse_time("02:15 am") == dt.time(2, 15)

    class BadAssertionError(AssertionError):
        def __str__(self):
            raise RuntimeError("cannot stringify assertion")

    logger = YydsLogger(
        "exc-tuple-none",
        log_dir=str(tmp_path),
        env="dev",
        enqueue=False,
        console_level="OFF",
        compression=None,
    )
    try:
        logger.logger.opt(exception=(ValueError, None, None)).error("valueless-tuple")
        try:
            raise BadAssertionError("bad")
        except BadAssertionError:
            logger.exception("bad-assertion-check")
    finally:
        logger.cleanup()

    content = (tmp_path / "exc-tuple-none.log").read_text(encoding="utf-8")
    assert "valueless-tuple\nValueError\n" in content
    assert "NoneType: None" not in content
    assert "bad-assertion-check" in content


def test_cleanup_during_interpreter_finalization_completes_without_deadlock_or_import_error(tmp_path):
    code = f"""
import sys
from yyds_logger import YydsLogger

flag_path = {str(tmp_path / "finalized.flag")!r}
lg = YydsLogger(
    "finalizing-cleanup",
    log_dir={str(tmp_path)!r},
    enqueue=False,
    console_level="OFF",
    compression=None,
    shutdown_timeout=0.5,
)
lg.setup_exception_handler()
lg.capture_std_logging(names=["finalizing.demo"], level="INFO")

class TrackSink:
    def write(self, msg):
        pass
    def stop(self, _open=open, _flag=flag_path, _is_fin=sys.is_finalizing):
        with _open(_flag, "w", encoding="utf-8") as f:
            f.write("stopped:" + str(_is_fin()))

lg.logger.add(TrackSink(), enqueue=False)
lg.info("before-finalizing")
lg._finalizer.detach()

class Holder:
    def __del__(self):
        lg.cleanup()

holder = Holder()
"""
    res = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        timeout=8,
        check=True,
    )
    assert res.stderr == ""
    flag_text = (tmp_path / "finalized.flag").read_text(encoding="utf-8")
    assert flag_text.startswith("stopped:")
    assert "before-finalizing" in (tmp_path / "finalizing-cleanup.log").read_text(encoding="utf-8")


def test_process_isolation_retention_cleans_dead_pid_logs_and_preserves_live_pids(tmp_path):
    dead_pid = 9999999
    old_ts = time.time() - 3600

    dead_orphan = tmp_path / f"svc.pid{dead_pid}.log"
    dead_archive = tmp_path / f"svc.pid{dead_pid}.2020-01-01_00-00-00_000000.log.gz"
    fresh_dead = tmp_path / f"svc.pid{dead_pid - 1}.log"
    other_service = tmp_path / f"other.pid{dead_pid}.log"
    current_active = tmp_path / f"svc.pid{os.getpid()}.log"

    for p in (dead_orphan, dead_archive, other_service):
        p.write_text("old-data", encoding="utf-8")
        os.utime(p, (old_ts, old_ts))
    fresh_dead.write_text("fresh-data", encoding="utf-8")

    logger = YydsLogger(
        "svc",
        log_dir=str(tmp_path),
        process_isolation=True,
        retention="10 seconds",
        compression="gz",
        enqueue=False,
        console_level="OFF",
    )
    try:
        assert not dead_orphan.exists()
        assert not dead_archive.exists()
        assert fresh_dead.exists()
        assert other_service.exists()
        assert current_active.exists()
    finally:
        logger.cleanup()


def test_reconfigure_same_path_does_not_invert_core_and_handler_locks(tmp_path, monkeypatch):
    logger = YydsLogger(
        "lock-order",
        log_dir=str(tmp_path),
        enqueue=True,
        console_level="OFF",
        compression=None,
    )
    observed = []
    orig_swap = logger._swap_managed_handlers

    def checked_swap(old_ids, new_ids, new_handlers):
        for handler in new_handlers.values():
            if handler._queue_lock is not None:
                observed.append(handler._queue_lock.locked())
            observed.append(handler._lock.locked())
        return orig_swap(old_ids, new_ids, new_handlers)

    try:
        monkeypatch.setattr(logger, "_swap_managed_handlers", checked_swap)
        logger.info("before-reconf")
        logger.reconfigure(file_level="DEBUG")
        logger.debug("after-reconf")
        logger.flush()
    finally:
        logger.cleanup()

    assert observed and all(flag is False for flag in observed)
    content = (tmp_path / "lock-order.log").read_text(encoding="utf-8")
    assert "before-reconf" in content
    assert "after-reconf" in content


def test_stdout_none_does_not_crash_and_console_enqueue_works(tmp_path, monkeypatch):
    monkeypatch.setattr(sys, "stdout", None)
    logger = YydsLogger(
        "no-stdout",
        log_dir=str(tmp_path),
        enqueue=False,
        compression=None,
    )
    try:
        assert len(logger._handler_ids) == 1
        logger.info("works-without-stdout")
    finally:
        logger.cleanup()
    assert "works-without-stdout" in (tmp_path / "no-stdout.log").read_text(encoding="utf-8")

    fake_stdout = io.StringIO()
    monkeypatch.setattr(sys, "stdout", fake_stdout)
    lg_async_console = YydsLogger(
        "async-console",
        log_dir=str(tmp_path),
        enqueue=True,
        console_enqueue=True,
        console_level="INFO",
        compression=None,
    )
    try:
        assert lg_async_console.config.console_enqueue is True
        lg_async_console.info("queued-console-line")
        lg_async_console.flush()
    finally:
        lg_async_console.cleanup()
    assert "queued-console-line" in fake_stdout.getvalue()


def test_async_compression_does_not_block_writer_and_completes_on_cleanup(tmp_path):
    import gzip
    from yyds_logger.yyds_loguru._file_sink import FileSink

    logger = YydsLogger(
        "async-gzip",
        log_dir=str(tmp_path),
        enqueue=True,
        async_compression=True,
        compression="gz",
        console_level="OFF",
    )
    try:
        assert logger.config.async_compression is True
        file_handler = next(
            h for h in logger.logger._core.handlers.values() if isinstance(h._sink, FileSink)
        )
        file_handler._sink._size_limit = 80
        orig_compress = file_handler._sink._compression_function
        compress_started = threading.Event()

        def slow_compress(path_in):
            compress_started.set()
            time.sleep(0.18)
            return orig_compress(path_in)

        file_handler._sink._compression_function = slow_compress

        logger.info("first-large-entry-" + "A" * 70)
        logger.flush()

        t0 = time.monotonic()
        logger.info("second-entry-triggers-rotation")
        logger.flush()
        flush_elapsed = time.monotonic() - t0
        assert flush_elapsed < 0.12
        assert compress_started.wait(timeout=1.0)
    finally:
        logger.cleanup()

    gz_files = list(tmp_path.glob("async-gzip*.log.gz"))
    assert len(gz_files) == 1
    with gzip.open(gz_files[0], "rt", encoding="utf-8") as f:
        assert "first-large-entry-" in f.read()
    assert "second-entry-triggers-rotation" in (tmp_path / "async-gzip.log").read_text(encoding="utf-8")


def test_watch_reopens_deleted_log_file_and_time_rotation_validation(tmp_path):
    from datetime import timedelta

    logger = YydsLogger(
        "watch-rot",
        log_dir=str(tmp_path),
        enqueue=True,
        watch=True,
        rotation="00:00",
        console_level="OFF",
        compression=None,
    )
    try:
        assert logger.config.watch is True
        assert logger.config.rotation == "00:00"
        log_path = tmp_path / "watch-rot.log"
        logger.info("before-unlink")
        logger.flush()
        assert "before-unlink" in log_path.read_text(encoding="utf-8")

        log_path.unlink()
        logger.info("after-unlink-recreated")
        logger.flush()
        assert log_path.exists()
        assert "after-unlink-recreated" in log_path.read_text(encoding="utf-8")

        logger.reconfigure(rotation=timedelta(hours=1))
        assert logger.config.rotation == timedelta(hours=1)

        with pytest.raises(ValueError):
            logger.reconfigure(rotation=True)
        with pytest.raises(ValueError):
            logger.reconfigure(rotation=-10)
        with pytest.raises(ValueError):
            logger.reconfigure(rotation="not-a-valid-rotation")
    finally:
        logger.cleanup()


def test_write_batch_failure_counts_all_records_and_error_interceptor_rate_limits(tmp_path):
    from yyds_logger.yyds_loguru._error_interceptor import ErrorInterceptor

    interceptor = ErrorInterceptor(True, 1, max_per_window=2, window_seconds=0.05)
    err_buf = io.StringIO()
    with contextlib.redirect_stderr(err_buf):
        for i in range(10):
            interceptor.print(None, exception=OSError(f"pipe-{i}"))
        first_output = err_buf.getvalue()
        assert first_output.count("--- Logging error in Loguru Handler #1 ---") == 2
        time.sleep(0.06)
        interceptor.print(None, exception=OSError("after-window"))
        second_output = err_buf.getvalue()
        assert "Suppressed 8 repeated logging errors" in second_output

    class FailingBatchSink:
        def write(self, msg):
            raise OSError("single-fail")

        def write_batch(self, msgs):
            raise OSError("enospc-batch")

        def stop(self):
            pass

        def tasks_to_complete(self):
            return []

    logger = YydsLogger(
        "batch-err",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="OFF",
        compression=None,
    )
    try:
        from yyds_logger.yyds_loguru._handler import Handler, Message

        file_handler = logger.logger._core.handlers[logger._handler_ids[-1]]
        dummy_handler = Handler(
            sink=FailingBatchSink(),
            name="fail-batch",
            levelno=0,
            formatter=file_handler._formatter,
            is_formatter_dynamic=False,
            filter_=None,
            colorize=False,
            serialize=False,
            defer_format=False,
            enqueue=False,
            queue_size=None,
            overflow_policy="block",
            queue_timeout=1.0,
            queue_backend="thread",
            shutdown_timeout=1.0,
            multiprocessing_context=None,
            error_interceptor=ErrorInterceptor(True, 99),
            exception_formatter=file_handler._exception_formatter,
            id_=99,
            levels_ansi_codes=logger.logger._core.levels_ansi_codes,
        )
        msgs = []
        for i in range(5):
            m = Message(f"m-{i}\n")
            m.record = {"message": f"m-{i}"}
            msgs.append(m)
        with contextlib.redirect_stderr(io.StringIO()):
            dummy_handler._flush_pending_writes(dummy_handler._lock, msgs)
        assert dummy_handler.sink_errors == 5
        assert msgs == []
    finally:
        logger.cleanup()


def test_datetime_atomic_cache_under_multithreaded_second_boundary():
    import datetime as dt
    from yyds_logger.yyds_loguru._datetime import _default_datetime_formatter, aware_now

    dt1 = dt.datetime(2026, 12, 16, 12, 0, 1, 999000)
    dt2 = dt.datetime(2026, 12, 16, 12, 0, 2, 1000)
    errors = []

    def worker(sample, expected):
        for _ in range(25000):
            out = _default_datetime_formatter(sample)
            if out != expected:
                errors.append((expected, out))
                break
        _ = aware_now()

    threads = [
        threading.Thread(target=worker, args=(dt1, "2026-12-16 12:00:01.999")),
        threading.Thread(target=worker, args=(dt2, "2026-12-16 12:00:02.001")),
        threading.Thread(target=worker, args=(dt1, "2026-12-16 12:00:01.999")),
        threading.Thread(target=worker, args=(dt2, "2026-12-16 12:00:02.001")),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []


def test_string_rotation_rejects_non_positive_values_and_enospc_still_runs_retention(tmp_path):
    from yyds_logger.yyds_loguru._file_sink import FileSink

    for bad_rot in ("0 MB", "-5 MB", "0 seconds", "-1 hour", "1e400 MB"):
        with pytest.raises(ValueError):
            YydsLogger(
                "bad-rot",
                log_dir=str(tmp_path),
                rotation=bad_rot,
                enqueue=False,
                console_level="OFF",
                compression=None,
            )

    logger = YydsLogger(
        "enospc-heal",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="OFF",
        retention="1 second",
        compression="gz",
    )
    try:
        fh = next(h for h in logger.logger._core.handlers.values() if isinstance(h._sink, FileSink))
        fh._sink._size_limit = 50
        expired_gz = tmp_path / "enospc-heal.2020-01-01_00-00-00_000000.log.gz"
        expired_gz.write_text("expired", encoding="utf-8")
        os.utime(expired_gz, (time.time() - 3600, time.time() - 3600))

        def fail_enospc(path_in):
            raise OSError("No space left on device")

        fh._sink._compression_function = fail_enospc
        with contextlib.redirect_stderr(io.StringIO()):
            logger.info("a" * 45)
            logger.info("b" * 45)
        assert not expired_gz.exists()
        assert logger.get_sink_errors() >= 1
    finally:
        logger.cleanup()


def test_dead_writer_fails_fast_on_flush_and_closes_cleanly_on_cleanup(tmp_path):
    logger = YydsLogger(
        "dead-writer-fast",
        log_dir=str(tmp_path),
        enqueue=True,
        console_level="OFF",
        compression=None,
        shutdown_timeout=2.0,
    )
    qh = logger._queue_handlers()[0]
    qh._queue.put(None)
    qh._thread.join(2.0)
    assert not qh._thread.is_alive()

    t0 = time.monotonic()
    with pytest.raises(RuntimeError, match="writer thread is not alive"):
        logger.flush()
    assert time.monotonic() - t0 < 0.2

    t1 = time.monotonic()
    logger.cleanup()
    assert time.monotonic() - t1 < 0.2
    assert logger._cleanup_state == "closed"


def test_watch_copytruncate_syncs_file_size_and_utf8_size_rotation_never_creates_empty_archive(tmp_path):
    from yyds_logger.yyds_loguru._file_sink import FileSink

    logger = YydsLogger(
        "watch-copytrunc",
        log_dir=str(tmp_path),
        enqueue=False,
        watch=True,
        rotation="200 B",
        console_level="OFF",
        compression=None,
    )
    try:
        assert logger.is_level_enabled(["INFO"]) is False  # type: ignore[arg-type]
        fh = next(h for h in logger.logger._core.handlers.values() if isinstance(h._sink, FileSink))
        log_path = tmp_path / "watch-copytrunc.log"

        # Single oversized UTF-8 message on empty file must not rotate a 0-byte archive.
        logger.info("中文日志" * 40)
        assert list(tmp_path.glob("watch-copytrunc.20*.log")) == []

        # Simulate logrotate copytruncate (in-place truncation, same inode).
        with open(log_path, "w", encoding="utf-8"):
            pass
        assert log_path.stat().st_size == 0

        logger.info("tiny")
        assert list(tmp_path.glob("watch-copytrunc.20*.log")) == []
        assert fh._sink._file_size == log_path.stat().st_size
    finally:
        logger.cleanup()


def test_aclose_closes_cleanly_when_writer_died_and_flush_async_fails_fast(tmp_path):
    async def scenario():
        logger = YydsLogger(
            "aclose-dead-writer",
            log_dir=str(tmp_path),
            enqueue=True,
            console_level="OFF",
            compression=None,
            shutdown_timeout=2.0,
        )
        qh = logger._queue_handlers()[0]
        qh._queue.put(None)
        qh._thread.join(2.0)
        assert not qh._thread.is_alive()

        t0 = time.monotonic()
        with pytest.raises(RuntimeError, match="writer thread is not alive"):
            await logger.flush_async()
        assert time.monotonic() - t0 < 0.2

        t1 = time.monotonic()
        await logger.aclose()
        assert time.monotonic() - t1 < 0.2
        assert logger._cleanup_state == "closed"

    asyncio.run(scenario())


def test_stdlib_bridge_isolates_bad_format_filters_empty_exc_and_preserves_stack_info(tmp_path):
    logger = YydsLogger(
        "stdlib-edge-cases",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="OFF",
        compression=None,
    )
    svc_name = f"stdlib.edge.{id(tmp_path)}"
    std_logger = logging.getLogger(svc_name)
    try:
        logger.capture_std_logging(names=[svc_name], level="DEBUG")
        with contextlib.redirect_stderr(io.StringIO()):
            # Must not raise TypeError into the calling application.
            std_logger.info("bad %s %s", 1)
        std_logger.error("outside-except", exc_info=(None, None, None))
        std_logger.info("with-stack", stack_info=True)
    finally:
        logger.cleanup()

    content = (tmp_path / "stdlib-edge-cases.log").read_text(encoding="utf-8")
    assert "outside-except" in content
    assert "NoneType: None" not in content
    assert "with-stack" in content
    assert "Stack (most recent call last):" in content


def test_health_checker_rejects_bool_nan_and_inf_thresholds():
    for bad_kwargs in (
        {"disk_warning_percent": True},
        {"disk_critical_percent": True},
        {"disk_warning_percent": float("nan")},
        {"disk_critical_percent": float("inf")},
        {"memory_warning_mb": True},
        {"memory_warning_mb": float("nan")},
        {"memory_warning_mb": float("inf")},
    ):
        with pytest.raises(ValueError):
            LogHealthChecker(**bad_kwargs)  # type: ignore[arg-type]


def test_relative_log_dir_and_pathlike_stay_anchored_across_os_chdir(tmp_path):
    from yyds_logger.yyds_loguru._file_sink import FileSink

    dir1 = tmp_path / "dir1"
    dir2 = tmp_path / "dir2"
    dir1.mkdir()
    dir2.mkdir()
    orig_cwd = os.getcwd()
    try:
        os.chdir(dir1)
        logger = YydsLogger(
            "rel-anchored",
            log_dir="logs",
            enqueue=False,
            console_level="OFF",
            compression=None,
        )
        try:
            fh = next(h for h in logger.logger._core.handlers.values() if isinstance(h._sink, FileSink))
            fh._sink._size_limit = 60
            logger.info("first-" + "a" * 50)

            os.chdir(dir2)
            health = logger.get_health()
            assert health["status"] == "healthy", health
            logger.info("second-after-chdir-" + "b" * 50)
            assert not (dir2 / "logs").exists()
            assert list((dir1 / "logs").glob("rel-anchored.20*.log"))
            assert "second-after-chdir-" in (dir1 / "logs" / "rel-anchored.log").read_text(encoding="utf-8")

            logger.reconfigure(log_dir=dir2)
            logger.info("reconfigured-via-path")
            assert "reconfigured-via-path" in (dir2 / "rel-anchored.log").read_text(encoding="utf-8")
        finally:
            logger.cleanup()
    finally:
        os.chdir(orig_cwd)


def test_builtin_retention_ignores_concurrently_deleted_files(tmp_path):
    from yyds_logger.yyds_loguru._file_sink import Retention

    missing = str(tmp_path / "already-deleted.log")
    old1 = tmp_path / "old1.log"
    old2 = tmp_path / "old2.log"
    old1.write_text("1", encoding="utf-8")
    old2.write_text("2", encoding="utf-8")
    old_ts = time.time() - 3600
    os.utime(old1, (old_ts, old_ts))
    os.utime(old2, (old_ts + 10, old_ts + 10))

    Retention.retention_count([missing, str(old1), str(old2)], 1)
    assert not old1.exists()
    assert old2.exists()

    Retention.retention_age([missing, str(old2)], 60)
    assert not old2.exists()


def test_handler_and_file_sink_have_no_reference_cycle_on_cleanup(tmp_path):
    import gc
    import weakref

    gc.collect()
    gc.disable()
    try:
        logger = YydsLogger(
            "no-cycle",
            log_dir=str(tmp_path),
            enqueue=True,
            console_level="OFF",
            compression=None,
        )
        handler = next(iter(logger.logger._core.handlers.values()))
        sink = handler._sink
        href = weakref.ref(handler)
        sref = weakref.ref(sink)
        del handler, sink
        logger.cleanup()
        assert href() is None
        assert sref() is None
    finally:
        gc.enable()
        gc.collect()


@pytest.mark.skipif(
    not hasattr(os, "fork") or not os.path.isdir("/proc/self/fd"),
    reason="POSIX os.fork() and /proc/self/fd required",
)
def test_fork_process_isolation_closes_inherited_parent_log_fd(tmp_path):
    log_dir = str(tmp_path)
    logger = YydsLogger(
        "fork-fd-clean",
        log_dir=log_dir,
        process_isolation=True,
        enqueue=True,
        console_level="OFF",
        compression=None,
    )
    parent_pid = os.getpid()
    try:
        logger.info("parent-only-record")
        logger.flush()

        r_fd, w_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            try:
                os.close(r_fd)
                child_pid = os.getpid()
                open_in_log_dir = []
                for fd_name in os.listdir("/proc/self/fd"):
                    try:
                        target = os.readlink(f"/proc/self/fd/{fd_name}")
                    except OSError:
                        continue
                    if log_dir in target:
                        open_in_log_dir.append(os.path.basename(target))
                logger.info("child-only-record")
                logger.cleanup()
                payload = "|".join(sorted(open_in_log_dir)).encode("utf-8")
                os.write(w_fd, payload)
                os.close(w_fd)
                os._exit(0 if f"fork-fd-clean.pid{parent_pid}.log" not in open_in_log_dir and f"fork-fd-clean.pid{child_pid}.log" in open_in_log_dir else 2)
            except BaseException:
                os._exit(3)

        os.close(w_fd)
        raw = os.read(r_fd, 4096).decode("utf-8")
        os.close(r_fd)
        _, status = os.waitpid(pid, 0)
        assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0, f"child open fds: {raw!r}"
        assert f"fork-fd-clean.pid{parent_pid}.log" not in raw
        assert f"fork-fd-clean.pid{pid}.log" in raw
    finally:
        logger.cleanup()

    parent_text = (tmp_path / f"fork-fd-clean.pid{parent_pid}.log").read_text(encoding="utf-8")
    assert parent_text.count("parent-only-record") == 1
    assert "child-only-record" not in parent_text


def test_locks_machinery_tiered_order_and_fork_safe_queue_depth(tmp_path):
    from yyds_logger.yyds_loguru import _locks_machinery
    from yyds_logger.yyds_loguru._simple_sinks import AsyncSink

    logger = YydsLogger(
        "tiered-locks",
        log_dir=str(tmp_path),
        enqueue=True,
        console_level="OFF",
        compression=None,
    )
    try:
        handler = next(iter(logger.logger._core.handlers.values()))
        if hasattr(os, "register_at_fork"):
            assert logger.logger._core.lock in _locks_machinery.logger_locks
            assert handler._lock in _locks_machinery.handler_locks
            assert handler._queue_lock in _locks_machinery.handler_locks
            assert handler._counter_lock in _locks_machinery.leaf_locks
            assert handler._flush_state_lock in _locks_machinery.leaf_locks
            assert handler._error_interceptor._rate_lock in _locks_machinery.leaf_locks

            async def dummy_sink(_msg):
                return None

            async_sink = AsyncSink(dummy_sink, None, handler._error_interceptor)
            assert async_sink._lock in _locks_machinery.leaf_locks

        # Simulate forked child querying queue_depth before lazy thread-queue reinit.
        orig_pid = handler._owner_process_pid
        handler._owner_process_pid = orig_pid + 999999
        try:
            assert handler.queue_depth == 0
        finally:
            handler._owner_process_pid = orig_pid
    finally:
        logger.cleanup()

    if hasattr(os, "fork"):
        # Stress concurrent logging + os.fork() in a clean subprocess (free of pytest-cov's
        # multithreaded trace lock) to verify tiered lock ordering never AB-BA deadlocks.
        script = f"""
import os, threading
from yyds_logger import YydsLogger

logger = YydsLogger(
    "fork-err-stress",
    log_dir={str(tmp_path)!r},
    process_isolation=True,
    enqueue=True,
    console_level="OFF",
    compression=None,
)
stop_flag = threading.Event()
def spam():
    while not stop_flag.is_set():
        logger.info("pre-fork-msg")

worker = threading.Thread(target=spam, daemon=True)
worker.start()
try:
    for _ in range(5):
        pid = os.fork()
        if pid == 0:
            try:
                logger.info("child-post-fork")
                logger.cleanup()
                os._exit(0)
            except BaseException:
                os._exit(4)
        _, status = os.waitpid(pid, 0)
        assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0
finally:
    stop_flag.set()
    worker.join(timeout=3.0)
    logger.cleanup()
"""
        proc = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            timeout=15.0,
        )
        assert proc.returncode == 0, proc.stderr


def test_complete_queue_wakes_immediately_on_concurrent_stop_or_writer_exit(tmp_path, monkeypatch):
    # Case 1: complete_queue races with stop() putting None ahead of FLUSH_MARKER.
    logger = YydsLogger(
        "flush-stop-race",
        log_dir=str(tmp_path),
        enqueue=True,
        console_level="OFF",
        compression=None,
        shutdown_timeout=10.0,
    )
    try:
        handler = next(iter(logger.logger._core.handlers.values()))
        gate = threading.Event()
        entered = threading.Event()
        orig_write = handler._sink.write

        def slow_write(msg):
            entered.set()
            gate.wait(timeout=2.0)
            return orig_write(msg)

        handler._sink.write = slow_write
        logger.info("trigger-slow")
        assert entered.wait(timeout=2.0)

        flush_errors = []

        def run_flush():
            try:
                handler.complete_queue(timeout=5.0)
            except BaseException as exc:
                flush_errors.append(exc)

        def run_stop():
            handler.stop(timeout=5.0)

        t_stop = threading.Thread(target=run_stop)
        t_flush = threading.Thread(target=run_flush)
        t_stop.start()
        time.sleep(0.03)
        t_flush.start()
        time.sleep(0.03)
        t0 = time.monotonic()
        gate.set()
        t_stop.join(timeout=2.0)
        t_flush.join(timeout=2.0)
        elapsed = time.monotonic() - t0
        assert not t_stop.is_alive()
        assert not t_flush.is_alive()
        assert elapsed < 1.5
        assert flush_errors == []
    finally:
        logger.cleanup()

    # Case 2: writer thread exits unexpectedly via BaseException while complete_queue is waiting.
    monkeypatch.setattr(threading, "excepthook", lambda _args: None)
    logger2 = YydsLogger(
        "flush-crash-wake",
        log_dir=str(tmp_path),
        enqueue=True,
        console_level="OFF",
        compression=None,
        shutdown_timeout=10.0,
    )
    try:
        handler2 = next(iter(logger2.logger._core.handlers.values()))
        gate2 = threading.Event()
        entered2 = threading.Event()

        def fatal_write(_msg):
            entered2.set()
            gate2.wait(timeout=2.0)
            raise BaseException("simulated fatal writer crash")

        handler2._sink.write = fatal_write
        logger2.info("crash-msg")
        assert entered2.wait(timeout=2.0)

        result = []

        def wait_flush():
            try:
                handler2.complete_queue(timeout=5.0)
            except BaseException as exc:
                result.append(exc)

        t_wait = threading.Thread(target=wait_flush)
        t_wait.start()
        time.sleep(0.03)
        t0 = time.monotonic()
        gate2.set()
        t_wait.join(timeout=2.0)
        elapsed = time.monotonic() - t0
        assert not t_wait.is_alive()
        assert elapsed < 1.5
        assert len(result) == 1 and isinstance(result[0], RuntimeError)
    finally:
        logger2.cleanup()


def test_atomic_compression_uses_temp_file_and_cleans_up(tmp_path):
    import gzip
    from yyds_logger.yyds_loguru._file_sink import Compression

    src = tmp_path / "atomic.2026-01-01_00-00-00.log"
    src.write_text("hello atomic gzip\n", encoding="utf-8")
    final_gz = tmp_path / "atomic.2026-01-01_00-00-00.log.gz"
    seen_targets = []

    def spy_compress(path_in, path_out):
        seen_targets.append(path_out)
        # Final destination must not exist yet while compression is in progress.
        assert not final_gz.exists()
        assert ".tmp." in os.path.basename(path_out)
        Compression.gzip_compress(path_in, path_out, compresslevel=6)

    Compression.compression(str(src), ".gz", spy_compress)
    assert len(seen_targets) == 1
    assert not src.exists()
    assert final_gz.exists()
    assert list(tmp_path.glob("*.tmp.*")) == []
    with gzip.open(final_gz, "rt", encoding="utf-8") as fh:
        assert fh.read() == "hello atomic gzip\n"

    # Verify failed compression removes temp file and never creates final target.
    src2 = tmp_path / "atomic_fail.2026-01-01_00-00-01.log"
    src2.write_text("keep me\n", encoding="utf-8")
    final_gz2 = tmp_path / "atomic_fail.2026-01-01_00-00-01.log.gz"

    def fail_compress(_path_in, path_out):
        with open(path_out, "wb") as fh:
            fh.write(b"corrupt")
        raise OSError("disk full")

    with pytest.raises(OSError, match="disk full"):
        Compression.compression(str(src2), ".gz", fail_compress)
    assert src2.exists()
    assert not final_gz2.exists()
    assert list(tmp_path.glob("*.tmp.*")) == []


def test_rotation_recovers_when_external_rotator_deletes_old_file(tmp_path):
    from yyds_logger.yyds_loguru._file_sink import FileSink

    logger = YydsLogger(
        "ext-rotate-race",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="OFF",
        compression=None,
    )
    try:
        fh = next(h for h in logger.logger._core.handlers.values() if isinstance(h._sink, FileSink))
        sink = fh._sink
        sink._size_limit = 40
        logger.info("initial-message-" + "x" * 35)

        orig_close = sink._close_file
        active_path = sink._file_path
        moved_once = [False]

        def close_and_external_move():
            orig_close()
            if not moved_once[0] and active_path and os.path.exists(active_path):
                moved_once[0] = True
                os.rename(active_path, active_path + ".external")

        sink._close_file = close_and_external_move
        logger.info("must-survive-external-rotation")
        assert logger.get_sink_errors() == 0
    finally:
        logger.cleanup()

    assert (tmp_path / "ext-rotate-race.log.external").exists()
    assert "must-survive-external-rotation" in (tmp_path / "ext-rotate-race.log").read_text(
        encoding="utf-8"
    )


def test_time_rotation_write_batch_avoids_per_message_stat_and_rotates_on_boundary(tmp_path):
    from datetime import timedelta
    from yyds_logger.yyds_loguru._file_sink import FileSink

    logger = YydsLogger(
        "time-batch-watch",
        log_dir=str(tmp_path),
        enqueue=True,
        defer_format=True,
        console_level="OFF",
        rotation="00:00",
        watch=True,
        compression=None,
    )
    try:
        fh = next(h for h in logger.logger._core.handlers.values() if isinstance(h._sink, FileSink))
        sink = fh._sink
        reopen_count = [0]
        orig_reopen = sink._reopen_if_needed

        def counted_reopen():
            reopen_count[0] += 1
            return orig_reopen()

        sink._reopen_if_needed = counted_reopen
        for i in range(1500):
            logger.info("批处理时间轮转日志 {}", i)
        logger.flush()
        # Batched writes must call _reopen_if_needed per batch, not once per message.
        assert reopen_count[0] < 300

        # Push rotation limit into the past to verify boundary rotation still triggers.
        sink._rotation_function._limit = sink._rotation_function._limit - timedelta(days=2)
        logger.info("triggers-time-rotation")
        logger.flush()
    finally:
        logger.cleanup()

    archives = list(tmp_path.glob("time-batch-watch.20*.log"))
    assert len(archives) >= 1
    assert "triggers-time-rotation" in (tmp_path / "time-batch-watch.log").read_text(encoding="utf-8")


def test_stream_sink_write_batch_and_console_enqueue_defer_format(tmp_path, monkeypatch):
    class CountingStream:
        def __init__(self):
            self.writes = []
            self.flushes = 0

        def write(self, text):
            self.writes.append(text)
            return len(text)

        def flush(self):
            self.flushes += 1

    stream = CountingStream()
    monkeypatch.setattr(sys, "stdout", stream)
    logger = YydsLogger(
        "console-batch",
        log_dir=str(tmp_path),
        enqueue=True,
        defer_format=True,
        console_enqueue=True,
        compression=None,
    )
    try:
        status = logger.get_queue_status()
        assert len(status["handlers"]) == 2
        assert all(item["defer_format"] for item in status["handlers"])
        assert all("sink_errors" in item and "pending_compressions" in item for item in status["handlers"])
        for i in range(400):
            logger.info("console-msg-{}", i)
        logger.flush()
    finally:
        logger.cleanup()

    combined = "".join(stream.writes)
    assert "console-msg-0" in combined
    assert "console-msg-399" in combined
    # Batching should coalesce 400 messages into far fewer than 400 write calls.
    assert len(stream.writes) < 250


def test_health_checker_counts_extended_archives_and_accepts_pathlike(tmp_path):
    for fname in ("a.log", "a.1.log.gz", "a.2.log.bz2", "a.3.log.xz", "a.4.log.tar.gz", "ignore.txt"):
        (tmp_path / fname).write_text("data", encoding="utf-8")
    result = LogHealthChecker(language="en").check_health(tmp_path)
    assert result["status"] in {"healthy", "warning", "critical"}
    assert result["metrics"]["log_files_count"] == 5


def test_aware_now_fast_path_edge_cases(monkeypatch):
    import datetime as dt_mod
    from yyds_logger.yyds_loguru import _datetime

    # Normal positive timestamp matches datetime.fromtimestamp to the microsecond.
    now = _datetime.aware_now()
    ref = dt_mod.datetime.fromtimestamp(now.timestamp(), now.tzinfo)
    assert abs((now - ref).total_seconds()) < 1e-6

    # Negative (pre-1970) timestamp falls back cleanly.
    monkeypatch.setattr(_datetime, "time", lambda: -100.25)
    neg = _datetime.aware_now()
    assert neg.year in (1969, 1970)

    # POSIX leap second (tm_sec == 60) is clamped safely to 59.
    class FakeLeapTime:
        tm_year = 2026
        tm_mon = 6
        tm_mday = 30
        tm_hour = 23
        tm_min = 59
        tm_sec = 60
        tm_gmtoff = 0
        tm_zone = "UTC"

    monkeypatch.setattr(_datetime, "_LAST_NOW", (None, None, None, 0, 0, 0, 0, 0, 0))
    monkeypatch.setattr(_datetime, "time", lambda: 1782863999.5)
    monkeypatch.setattr(_datetime, "localtime", lambda _ts: FakeLeapTime())
    leap_dt = _datetime.aware_now()
    assert leap_dt.second == 59
    assert leap_dt.microsecond == 500000


def test_rotation_time_weekday_accuracy_and_o1_advancement_on_clock_jump(tmp_path):
    import datetime as dt
    from types import SimpleNamespace
    from yyds_logger.yyds_loguru._file_sink import FileSink

    # 1. Friday 2026-12-18 10:00 UTC + "monday at 12:00" must schedule Monday 2026-12-21 12:00.
    p_fri = tmp_path / "fri.log"
    p_fri.write_text("", encoding="utf-8")
    fri_10 = dt.datetime(2026, 12, 18, 10, 0, tzinfo=dt.timezone.utc)
    os.utime(p_fri, (fri_10.timestamp(), fri_10.timestamp()))
    rot_fri = FileSink._make_rotation_function("monday at 12:00")
    with open(p_fri, "a", encoding="utf-8") as fh:
        assert rot_fri(SimpleNamespace(record={"time": fri_10}), fh) is False
    assert rot_fri._limit == dt.datetime(2026, 12, 21, 12, 0)
    assert rot_fri._limit.weekday() == 0

    # 2. Monday 2026-12-21 10:00 UTC + "monday at 12:00" stays same-day Monday 12:00.
    p_mon1 = tmp_path / "mon1.log"
    p_mon1.write_text("", encoding="utf-8")
    mon_10 = dt.datetime(2026, 12, 21, 10, 0, tzinfo=dt.timezone.utc)
    os.utime(p_mon1, (mon_10.timestamp(), mon_10.timestamp()))
    rot_mon1 = FileSink._make_rotation_function("monday at 12:00")
    with open(p_mon1, "a", encoding="utf-8") as fh:
        assert rot_mon1(SimpleNamespace(record={"time": mon_10}), fh) is False
    assert rot_mon1._limit == dt.datetime(2026, 12, 21, 12, 0)

    # 3. Monday 2026-12-21 14:00 UTC + "monday at 12:00" advances to next Monday 2026-12-28 12:00.
    p_mon2 = tmp_path / "mon2.log"
    p_mon2.write_text("", encoding="utf-8")
    mon_14 = dt.datetime(2026, 12, 21, 14, 0, tzinfo=dt.timezone.utc)
    os.utime(p_mon2, (mon_14.timestamp(), mon_14.timestamp()))
    rot_mon2 = FileSink._make_rotation_function("monday at 12:00")
    with open(p_mon2, "a", encoding="utf-8") as fh:
        assert rot_mon2(SimpleNamespace(record={"time": mon_14}), fh) is False
    assert rot_mon2._limit == dt.datetime(2026, 12, 28, 12, 0)

    # 4. 50-year jump (1975 -> 2026) must complete in O(1) without hanging the writer.
    old_ts = dt.datetime(1975, 1, 1, 0, 0, tzinfo=dt.timezone.utc)
    now_ts = dt.datetime(2026, 12, 18, 14, 30, tzinfo=dt.timezone.utc)
    for spec in ("10 seconds", "00:00", "monday at 12:00", "hourly"):
        p_jump = tmp_path / f"jump_{spec.replace(' ', '_').replace(':', '_')}.log"
        p_jump.write_text("", encoding="utf-8")
        os.utime(p_jump, (old_ts.timestamp(), old_ts.timestamp()))
        rot = FileSink._make_rotation_function(spec)
        t0 = time.monotonic()
        with open(p_jump, "a", encoding="utf-8") as fh:
            assert rot(SimpleNamespace(record={"time": now_ts}), fh) is True
        assert time.monotonic() - t0 < 0.1
        assert rot._limit > now_ts.replace(tzinfo=None)


def test_mp_queued_writer_exits_cleanly_on_closed_pipe_without_spinning(tmp_path):
    for exc_factory in (
        lambda: EOFError("pipe closed"),
        lambda: ValueError("handle is closed"),
    ):
        logger = YydsLogger(
            "mp-closed-pipe",
            log_dir=str(tmp_path),
            enqueue=True,
            queue_backend="multiprocessing",
            console_level="OFF",
            compression=None,
            shutdown_timeout=5.0,
        )
        try:
            handler = next(iter(logger.logger._core.handlers.values()))

            class BrokenQueue:
                def __init__(self, make_exc):
                    self._make_exc = make_exc
                    self.calls = 0

                def get(self):
                    self.calls += 1
                    raise self._make_exc()

                def close(self):
                    pass

            # Stop the real writer, then verify _queued_writer exits immediately on BrokenQueue.
            orig_queue = handler._queue
            handler._queue = BrokenQueue(exc_factory)
            stderr_buf = io.StringIO()
            t0 = time.monotonic()
            with contextlib.redirect_stderr(stderr_buf):
                handler._queued_writer()
            assert time.monotonic() - t0 < 0.5
            assert handler._queue.calls == 1
            assert handler._writer_exited is True
            handler._queue = orig_queue
            handler._writer_exited = False
        finally:
            logger.cleanup()


def test_exception_formatter_handles_custom_bool_exceptions_and_base_exception_group(tmp_path):
    class EmptyBoolError(Exception):
        def __bool__(self):
            return False

    class BadBoolError(Exception):
        def __bool__(self):
            raise RuntimeError("bool exploded")

    logger = YydsLogger(
        "exc-bool-group",
        log_dir=str(tmp_path),
        env="dev",
        enqueue=False,
        console_level="OFF",
        compression=None,
    )
    try:
        try:
            try:
                raise ValueError("hidden-root-cause")
            except ValueError as cause:
                raise EmptyBoolError("outer-empty-bool") from cause
        except EmptyBoolError as exc:
            logger.exception("case-empty-bool-exc")
            logger.logger.opt(exception=exc).error("case-empty-bool-opt")

        try:
            raise BadBoolError("outer-bad-bool")
        except BadBoolError as exc:
            logger.exception("case-bad-bool-exc")
            logger.logger.opt(exception=exc).error("case-bad-bool-opt")

        # Malformed non-type exc_type must not crash issubclass().
        logger.logger.opt(exception=("not-a-type", None, None)).error("case-malformed-type")

        import builtins

        base_exc_group = getattr(builtins, "BaseExceptionGroup", None)
        if base_exc_group is not None:
            try:
                raise base_exc_group("bg-root", [KeyboardInterrupt("inner-kbd-int")])
            except base_exc_group:
                logger.exception("case-base-exc-group")

        assert logger.get_sink_errors() == 0
    finally:
        logger.cleanup()

    content = (tmp_path / "exc-bool-group.log").read_text(encoding="utf-8")
    assert content.count("hidden-root-cause") >= 2
    assert content.count("outer-bad-bool") >= 2
    assert "case-malformed-type" in content
    if sys.version_info >= (3, 11):
        assert "inner-kbd-int" in content


def test_json_serialize_emits_strict_rfc8259_for_nan_inf_tuple_keys_and_cycles(tmp_path):
    import json

    def reject_non_rfc8259(token):
        raise ValueError(f"non-RFC8259 JSON constant: {token}")

    logger = YydsLogger(
        "strict-json",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="OFF",
        serialize=True,
        compression=None,
    )
    try:
        cyc: dict = {"tag": "cycle"}
        cyc["self"] = cyc
        logger.bind(
            bad_nan=float("nan"),
            bad_inf=float("inf"),
            bad_ninf=float("-inf"),
            tuple_map={(1, 2): "pair"},
            cyclic=cyc,
            tags={"a", "b"},
        ).error("critical-payment-event")
        assert logger.get_queue_serialization_errors() == 0
        assert logger.get_sink_errors() == 0
    finally:
        logger.cleanup()

    lines = [
        line
        for line in (tmp_path / "strict-json.log").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert len(lines) == 1
    parsed = json.loads(lines[0], parse_constant=reject_non_rfc8259)
    extra = parsed["record"]["extra"]
    assert parsed["record"]["message"] == "critical-payment-event"
    assert extra["bad_nan"] == "nan"
    assert extra["bad_inf"] == "inf"
    assert extra["bad_ninf"] == "-inf"
    assert extra["tuple_map"]["(1, 2)"] == "pair"
    assert extra["cyclic"]["self"] == "<circular dict>"
    assert sorted(extra["tags"]) == ["a", "b"]


def test_cleanup_records_sink_and_compression_errors_raised_during_shutdown(tmp_path):
    from yyds_logger.yyds_loguru._file_sink import FileSink

    logger = YydsLogger(
        "shutdown-metrics",
        log_dir=str(tmp_path),
        enqueue=True,
        console_level="OFF",
        compression="gz",
        async_compression=True,
    )
    try:
        fh = next(h for h in logger.logger._core.handlers.values() if isinstance(h._sink, FileSink))
        sink = fh._sink
        sink._size_limit = 60
        allow_fail = threading.Event()
        started = threading.Event()

        def fail_during_shutdown(_path):
            started.set()
            allow_fail.wait(timeout=2.0)
            raise OSError("ENOSPC during shutdown drain")

        sink._compression_function = fail_during_shutdown
        with contextlib.redirect_stderr(io.StringIO()):
            logger.info("first-" + "a" * 50)
            logger.info("second-triggers-async-compress-" + "b" * 50)
            assert started.wait(timeout=2.0)

            def release_soon():
                time.sleep(0.05)
                allow_fail.set()

            releaser = threading.Thread(target=release_soon, daemon=True)
            releaser.start()
            logger.cleanup()
            releaser.join(timeout=2.0)
    finally:
        logger.cleanup()

    assert logger.get_sink_errors() >= 1


def test_flush_async_no_spurious_timeout_without_tasks_and_closes_coro_on_timeout(tmp_path):
    import warnings

    async def scenario():
        logger = YydsLogger(
            "async-deadline",
            log_dir=str(tmp_path),
            enqueue=False,
            console_level="OFF",
            compression=None,
        )
        try:
            # Already-expired deadline with zero async tasks must succeed cleanly.
            await logger._flush_async_internal(deadline=time.monotonic() - 1.0)

            # With an async coroutine task and expired deadline, raise TimeoutError
            # and close the unawaited coroutine so no RuntimeWarning is emitted.
            closed_flag = [False]

            async def pending_coro():
                try:
                    await asyncio.sleep(10)
                finally:
                    closed_flag[0] = True

            class FakeCompleter:
                def __init__(self, coro):
                    self._tasks = [coro]

                def __await__(self):
                    for task in self._tasks:
                        yield from task.__await__()

            coro = pending_coro()
            orig_complete = logger.logger.complete
            logger.logger.complete = lambda timeout=None: FakeCompleter(coro)
            try:
                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter("always", RuntimeWarning)
                    with pytest.raises(TimeoutError):
                        await logger._flush_async_internal(deadline=time.monotonic() - 1.0)
                assert coro.cr_frame is None
                assert not any("never awaited" in str(w.message) for w in caught)
            finally:
                logger.logger.complete = orig_complete
        finally:
            await logger.aclose()

    asyncio.run(scenario())


def test_decorator_level_parse_time_bool_guards_and_profiling_level_gate(tmp_path, monkeypatch):
    import datetime as dt
    import inspect
    from yyds_logger.yyds_loguru._string_parsers import parse_time

    # 1. Locale-independent 12-hour AM/PM time parsing.
    assert parse_time("12:00 AM") == dt.time(0, 0)
    assert parse_time("12:30 PM") == dt.time(12, 30)
    assert parse_time("10:30PM") == dt.time(22, 30)
    assert parse_time("1:05 am") == dt.time(1, 5)
    for bad in ("0:30 AM", "13:00 PM"):
        with pytest.raises(ValueError):
            parse_time(bad)

    # 2. Falsy non-str custom_format rejected.
    for bad_fmt in (False, 0, []):
        with pytest.raises(TypeError):
            YydsLogger(
                "bad-fmt",
                log_dir=str(tmp_path),
                custom_format=bad_fmt,  # type: ignore[arg-type]
                enqueue=False,
                console_level="OFF",
            )

    # 3. log_decorator(level="WARNING", trace=True) logs summary, traceback, and call chain at WARNING.
    logger = YydsLogger(
        "dec-warn-trace",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="OFF",
        file_level="WARNING",
        compression=None,
    )
    try:
        # Direct embedded logger rejects bool levels/handler_ids.
        with pytest.raises(TypeError):
            logger.logger.add(lambda _m: None, level=True)  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            logger.logger.remove(False)  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            logger.logger.level("BOOL_LVL", no=True)  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            logger.logger.log(True, "bad-bool-level")  # type: ignore[arg-type]

        def inner_boom():
            raise ValueError("warning-level-boom")

        @logger.log_decorator(level="WARNING", trace=True, reraise=False)
        def outer_call():
            return inner_boom()

        assert outer_call() is None

        # 4. profiling.print_report skips getsourcelines when INFO is filtered out.
        source_called = [False]
        orig_getsourcelines = inspect.getsourcelines

        def spy_getsourcelines(obj):
            source_called[0] = True
            return orig_getsourcelines(obj)

        monkeypatch.setattr(inspect, "getsourcelines", spy_getsourcelines)
        from yyds_logger.profiling import print_report

        print_report(logger, outer_call, 1.0, {}, {})
        assert source_called[0] is False
    finally:
        logger.cleanup()

    content = (tmp_path / "dec-warn-trace.log").read_text(encoding="utf-8")
    assert "warning-level-boom" in content
    assert "| WARNING" in content
    assert "| ERROR" not in content


def test_contextualize_does_not_block_event_loop_during_flush_async(tmp_path):
    async def scenario():
        logger = YydsLogger(
            "ctx-nonblock",
            log_dir=str(tmp_path),
            enqueue=True,
            console_level="OFF",
            compression=None,
        )
        try:
            handler = next(iter(logger.logger._core.handlers.values()))
            gate = threading.Event()
            entered = threading.Event()
            orig_write = handler._sink.write

            def slow_write(msg):
                entered.set()
                gate.wait(timeout=2.0)
                return orig_write(msg)

            handler._sink.write = slow_write
            logger.info("slow-item")
            assert entered.wait(timeout=2.0)

            flush_task = asyncio.create_task(logger.flush_async())
            await asyncio.sleep(0.05)

            releaser = threading.Timer(0.25, gate.set)
            releaser.start()
            try:
                t0 = time.monotonic()
                with logger.contextualize(trace_id="fast-ctx"):
                    assert logger.logger._core.context.get().get("trace_id") == "fast-ctx"
                elapsed = time.monotonic() - t0
                assert elapsed < 0.08, f"contextualize blocked event loop for {elapsed:.3f}s"
                await flush_task
            finally:
                gate.set()
                releaser.cancel()
        finally:
            await logger.aclose()

    asyncio.run(scenario())


def test_reconfigure_swap_syncs_concurrent_custom_level_color_formats(tmp_path):
    class TtyStream(io.StringIO):
        def isatty(self):
            return True

    stream = TtyStream()
    orig_stdout = sys.stdout
    sys.stdout = stream
    try:
        logger = YydsLogger(
            "swap-level-color",
            log_dir=str(tmp_path),
            enqueue=False,
            compression=None,
        )
        try:
            orig_swap = logger._swap_managed_handlers

            def swap_with_concurrent_level(old_ids, new_ids, new_handlers):
                # Register a new level AFTER staged handlers were built, right before swap.
                logger.level("MID_SWAP", no=26, color="<cyan>")
                return orig_swap(old_ids, new_ids, new_handlers)

            logger._swap_managed_handlers = swap_with_concurrent_level  # type: ignore[method-assign]
            logger.reconfigure(file_level="DEBUG")
            logger.log("MID_SWAP", "colored-mid-swap-msg")
            assert logger.get_sink_errors() == 0
        finally:
            logger.cleanup()
    finally:
        sys.stdout = orig_stdout

    assert "colored-mid-swap-msg" in stream.getvalue()


def test_logger_log_rejects_bool_even_after_int_0_and_1_cached_and_lockfree_memoize(tmp_path):
    from yyds_logger.yyds_loguru._handler import memoize

    logger = YydsLogger(
        "bool-cache-bypass",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="OFF",
        compression=None,
    )
    try:
        logger.logger.log(0, "level-zero")
        logger.logger.log(1, "level-one")
        with pytest.raises(TypeError):
            logger.logger.log(False, "must-fail-false")  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            logger.logger.log(True, "must-fail-true")  # type: ignore[arg-type]
    finally:
        logger.cleanup()

    calls = [0]

    @memoize
    def compute(x):
        calls[0] += 1
        return x * 2

    assert compute(3) == 6
    assert compute(3) == 6
    assert calls[0] == 1
    for i in range(100):
        assert compute(i) == i * 2


def test_retention_cleans_dead_pid_tmp_skips_symlinks_and_write_error_syncs_file_size(tmp_path):
    from yyds_logger.yyds_loguru._file_sink import FileSink

    dead_pid = 9999998
    live_pid = os.getpid()
    old_ts = time.time() - 3600

    dead_tmp = tmp_path / f"rem.pid{dead_pid}.2026-01-01_00-00-00.log.gz.tmp.{dead_pid}.12345"
    live_tmp = tmp_path / f"rem.pid{live_pid}.2026-01-01_00-00-00.log.gz.tmp.{live_pid}.12345"
    dead_tmp.write_bytes(b"stale-tmp")
    live_tmp.write_bytes(b"active-tmp")
    os.utime(dead_tmp, (old_ts, old_ts))
    os.utime(live_tmp, (old_ts, old_ts))

    target_real = tmp_path / "external_real.log"
    target_real.write_text("keep", encoding="utf-8")
    symlink_archive = tmp_path / f"rem.pid{dead_pid}.2026-01-01_00-00-00.log.gz"
    symlink_created = False
    try:
        os.symlink(target_real, symlink_archive)
        symlink_created = True
    except (OSError, NotImplementedError):
        pass

    logger = YydsLogger(
        "rem",
        log_dir=str(tmp_path),
        process_isolation=True,
        retention="10 seconds",
        compression="gz",
        enqueue=False,
        console_level="OFF",
    )
    try:
        assert not dead_tmp.exists()
        assert live_tmp.exists()
        if symlink_created:
            assert symlink_archive.is_symlink()
            assert target_real.exists()

        # Verify FileSink syncs _file_size from OS after partial write OSError.
        fh = next(h for h in logger.logger._core.handlers.values() if isinstance(h._sink, FileSink))
        sink = fh._sink
        real_file = sink._file

        class PartialFailFile:
            def __init__(self, inner):
                self._inner = inner

            def write(self, data):
                self._inner.write(data[:10])
                self._inner.flush()
                raise OSError("simulated ENOSPC after partial write")

            def fileno(self):
                return self._inner.fileno()

            def __getattr__(self, name):
                return getattr(self._inner, name)

        before_size = sink._file_size
        sink._file = PartialFailFile(real_file)
        try:
            with pytest.raises(OSError, match="ENOSPC"):
                sink.write("0123456789abcdefghij\n")
            assert sink._file_size == before_size + 10
        finally:
            sink._file = real_file
    finally:
        logger.cleanup()


def test_reconfigure_same_path_has_no_toctou_permission_error_during_rotation(tmp_path, monkeypatch):
    logger = YydsLogger(
        "toctou-reconf",
        log_dir=str(tmp_path),
        enqueue=False,
        console_level="OFF",
        compression=None,
    )
    try:
        log_file = tmp_path / "toctou-reconf.log"
        assert log_file.exists()
        orig_open = os.open

        def vanish_on_probe(path, flags, *args, **kwargs):
            if os.path.abspath(path) == str(log_file) and (flags & os.O_WRONLY):
                raise FileNotFoundError(path)
            return orig_open(path, flags, *args, **kwargs)

        monkeypatch.setattr(os, "open", vanish_on_probe)
        # File disappearing mid-rotation must NOT raise a false PermissionError.
        logger.reconfigure(file_level="DEBUG")

        def deny_on_probe(path, flags, *args, **kwargs):
            if os.path.abspath(path) == str(log_file) and (flags & os.O_WRONLY):
                raise PermissionError(path)
            return orig_open(path, flags, *args, **kwargs)

        monkeypatch.setattr(os, "open", deny_on_probe)
        with pytest.raises(PermissionError):
            logger.reconfigure(file_level="INFO")
    finally:
        logger.cleanup()


def test_async_compression_retention_never_deletes_queued_or_active_files(tmp_path):
    from yyds_logger.yyds_loguru import create_logger

    # 1. Rapid {time} rotations with retention=2 must not delete queued or active files.
    dir_r2 = tmp_path / "r2"
    dir_r2.mkdir()
    lg = create_logger(register_atexit=False)
    hid = lg.add(
        str(dir_r2 / "t_{time:YYYYMMDD_HHmmss_SSSSSS}.log"),
        rotation="100 B",
        retention=2,
        compression="gz",
        async_compression=True,
        format="{message}",
    )
    handler = lg._core.handlers[hid]
    for i in range(60):
        lg.info(f"msg-{i:03d}-" + "x" * 60)
    lg.remove(hid)

    files = sorted(p.name for p in dir_r2.iterdir())
    assert handler._sink_errors == 0
    assert handler._sink.pending_compressions == 0
    gz_files = [f for f in files if f.endswith(".gz")]
    log_files = [f for f in files if f.endswith(".log")]
    assert len(gz_files) <= 2
    assert len(log_files) == 1
    assert "msg-059-" in (dir_r2 / log_files[0]).read_text(encoding="utf-8")

    # 2. retention=0 + async_compression=True must preserve the final active file across stop().
    dir_r0 = tmp_path / "r0"
    dir_r0.mkdir()
    lg0 = create_logger(register_atexit=False)
    hid0 = lg0.add(
        str(dir_r0 / "r0_{time:YYYYMMDD_HHmmss_SSSSSS}.log"),
        rotation="100 B",
        retention=0,
        compression="gz",
        async_compression=True,
        format="{message}",
    )
    handler0 = lg0._core.handlers[hid0]
    for i in range(40):
        lg0.info(f"r0-{i:03d}-" + "y" * 60)
    lg0.remove(hid0)

    files0 = sorted(p.name for p in dir_r0.iterdir())
    assert handler0._sink_errors == 0
    log_files0 = [f for f in files0 if f.endswith(".log")]
    assert len(log_files0) == 1
    assert "r0-039-" in (dir_r0 / log_files0[0]).read_text(encoding="utf-8")

    # 3. High-volume burst (>32 queued -> synchronous fallback concurrent with _bg_worker).
    dir_burst = tmp_path / "burst"
    dir_burst.mkdir()
    lgb = create_logger(register_atexit=False)
    hidb = lgb.add(
        str(dir_burst / "burst.log"),
        rotation="100 B",
        retention=3,
        compression="gz",
        async_compression=True,
        format="{message}",
    )
    handlerb = lgb._core.handlers[hidb]
    for i in range(180):
        lgb.info(f"burst-{i:04d}-" + "z" * 80)
    lgb.remove(hidb)

    filesb = sorted(p.name for p in dir_burst.iterdir())
    assert handlerb._sink_errors == 0
    assert not any(".tmp." in f for f in filesb)
    assert "burst.log" in filesb
    assert "burst-0179-" in (dir_burst / "burst.log").read_text(encoding="utf-8")


def test_multiprocessing_spawn_and_cross_process_complete_after_parent_flushes(tmp_path):
    repo_root = str(Path(__file__).resolve().parents[1])
    script = tmp_path / "spawn_complete_check.py"
    log_path = tmp_path / "spawn.log"
    script.write_text(
        f"""
import multiprocessing as mp
from pathlib import Path
from yyds_logger.yyds_loguru import create_logger

def worker(lg, ready, go):
    ready.set()
    go.wait(timeout=10)
    lg.info("child-spawn-msg")
    lg.complete(timeout=5.0)

if __name__ == "__main__":
    ctx = mp.get_context("spawn")
    lg = create_logger(register_atexit=False)
    hid = lg.add(
        {str(log_path)!r},
        enqueue=True,
        queue_backend="multiprocessing",
        context=ctx,
        format="{{message}}",
    )
    lg.info("parent-1")
    ready = ctx.Event()
    go = ctx.Event()
    proc = ctx.Process(target=worker, args=(lg, ready, go))
    proc.start()
    assert ready.wait(timeout=10)
    # Advance parent local _flush_seq beyond child's initial 0 before child flushes.
    lg.complete(timeout=5.0)
    lg.complete(timeout=5.0)
    go.set()
    proc.join(timeout=10)
    assert proc.exitcode == 0, f"child exitcode={{proc.exitcode}}"
    lg.info("parent-2")
    lg.complete(timeout=5.0)
    lg.remove(hid)
""",
        encoding="utf-8",
    )
    env = {**os.environ, "PYTHONPATH": repo_root}
    result = subprocess.run(
        [sys.executable, str(script)],
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
    )
    assert result.returncode == 0, f"stdout={result.stdout}\nstderr={result.stderr}"
    content = log_path.read_text(encoding="utf-8")
    assert "parent-1\n" in content
    assert "child-spawn-msg\n" in content
    assert "parent-2\n" in content


def test_local_complete_ignores_stale_remote_flush_marker(tmp_path):
    from yyds_logger.yyds_loguru import create_logger
    from yyds_logger.yyds_loguru._handler import _FLUSH_MARKER

    lg = create_logger(register_atexit=False)
    gate = threading.Event()
    seen = []

    def slow_sink(msg):
        if "hold" in str(msg):
            gate.wait(timeout=2.0)
        seen.append(str(msg).strip())

    hid = lg.add(slow_sink, enqueue=True, queue_backend="thread", format="{message}")
    handler = lg._core.handlers[hid]
    try:
        lg.info("hold")
        # Inject a stale remote flush marker (seq=None) ahead of a new log record.
        handler._queue.put((_FLUSH_MARKER, None))
        lg.info("after-stale-remote")

        releaser = threading.Timer(0.15, gate.set)
        releaser.start()
        try:
            lg.complete(timeout=2.0)
        finally:
            gate.set()
            releaser.cancel()
        assert "after-stale-remote" in seen
    finally:
        lg.remove(hid)


def test_file_sink_retention_rejects_negative_and_bool_values():
    from yyds_logger.yyds_loguru._file_sink import FileSink

    for bad in (-1, -100, True, False, timedelta(seconds=-5), "-5 days"):
        with pytest.raises(ValueError):
            FileSink._make_retention_function(bad)

    assert FileSink._make_retention_function(0) is not None
    assert FileSink._make_retention_function(3) is not None
    assert FileSink._make_retention_function(timedelta(0)) is not None
    assert FileSink._make_retention_function("0 seconds") is not None


def test_standard_sink_defer_format_exc_info_obeys_logging_contract():
    import traceback
    from yyds_logger.yyds_loguru import create_logger

    records = []

    class StrictExcHandler(logging.Handler):
        def emit(self, record):
            if record.exc_info is not None:
                # Downstream integrations (Sentry/OTel/formatters) require valid exc_info.
                traceback.format_exception(*record.exc_info)
            records.append((record.exc_info, record.getMessage()))

    # 1. defer_format=True: record.exc_info must not contain bool/str placeholders.
    lg = create_logger(register_atexit=False)
    hid = lg.add(
        StrictExcHandler(),
        enqueue=True,
        queue_backend="thread",
        defer_format=True,
        catch=False,
        format="{message}",
    )
    try:
        1 / 0
    except ZeroDivisionError:
        lg.exception("defer-std-exc")
    lg.complete()
    lg.remove(hid)

    assert len(records) == 1
    assert records[0][0] is None
    assert "ZeroDivisionError" in records[0][1]

    # 2. Sync StandardSink still preserves real (type, BaseException, TracebackType).
    records.clear()
    lg_sync = create_logger(register_atexit=False)
    hid_sync = lg_sync.add(StrictExcHandler(), enqueue=False, catch=False, format="{message}")
    try:
        1 / 0
    except ZeroDivisionError:
        lg_sync.exception("sync-std-exc")
    lg_sync.remove(hid_sync)

    assert len(records) == 1
    assert records[0][0] is not None
    assert records[0][0][0] is ZeroDivisionError
    assert isinstance(records[0][0][1], ZeroDivisionError)


def test_logger_parse_encoding_and_stub_signatures(tmp_path):
    from yyds_logger.yyds_loguru import create_logger

    lg = create_logger(register_atexit=False)
    zh_log = tmp_path / "utf8_zh.log"
    zh_log.write_text("INFO | 启动成功\nERROR | 磁盘告警\n", encoding="utf-8")

    parsed = list(lg.parse(zh_log, r"(?P<lvl>\w+) \| (?P<msg>.*)", encoding="utf-8"))
    assert parsed == [
        {"lvl": "INFO", "msg": "启动成功"},
        {"lvl": "ERROR", "msg": "磁盘告警"},
    ]

    pyi_path = Path(__file__).resolve().parents[1] / "yyds_logger" / "yyds_loguru" / "__init__.pyi"
    pyi_text = pyi_path.read_text(encoding="utf-8")
    assert "rotation: Optional[Union[str, int, float, time, timedelta, RotationFunction]]" in pyi_text
    assert "encoding: Optional[str] = ..." in pyi_text


def test_worker_thread_cleanup_with_signal_handlers_flushes_and_closes_cleanly(tmp_path):
    previous_sigterm = signal.getsignal(signal.SIGTERM)
    previous_sigint = signal.getsignal(signal.SIGINT)
    forwarded = []

    def app_handler(signum, frame):
        forwarded.append(signum)

    signal.signal(signal.SIGTERM, app_handler)
    try:
        lg = YydsLogger(
            "worker-sig-clean",
            log_dir=str(tmp_path),
            console_level="OFF",
            enqueue=True,
            queue_backend="thread",
            compression=None,
        )
        lg.setup_signal_handlers()
        lg.info("worker-flushed-marker")

        err = []

        def run_cleanup():
            try:
                lg.cleanup()
            except BaseException as exc:
                err.append(exc)

        t = threading.Thread(target=run_cleanup)
        t.start()
        t.join(timeout=5.0)
        assert not t.is_alive()
        assert err == []
        assert lg._cleanup_state == "closed"
        assert "worker-flushed-marker" in (tmp_path / "worker-sig-clean.log").read_text(encoding="utf-8")

        # Installed handler on main thread transparently restores and forwards.
        installed = signal.getsignal(signal.SIGTERM)
        installed(signal.SIGTERM, None)
        assert forwarded == [signal.SIGTERM]
        assert signal.getsignal(signal.SIGTERM) is app_handler

        # Global signal_handlers resource was released so a successor logger can claim it.
        lg2 = YydsLogger(
            "worker-sig-successor",
            log_dir=str(tmp_path),
            console_level="OFF",
            enqueue=False,
            compression=None,
        )
        try:
            lg2.setup_signal_handlers()
        finally:
            lg2.cleanup()

        # Even if a hook restore raises, cleanup still flushes and closes handlers before re-raising.
        lg3 = YydsLogger(
            "hook-fail-still-flushes",
            log_dir=str(tmp_path),
            console_level="OFF",
            enqueue=True,
            queue_backend="thread",
            compression=None,
        )
        lg3.info("must-flush-despite-hook-error")
        lg3._restore_std_logging = lambda: (_ for _ in ()).throw(RuntimeError("hook-boom"))  # type: ignore[method-assign]
        with pytest.raises(RuntimeError, match="hook-boom"):
            lg3.cleanup()
        assert "must-flush-despite-hook-error" in (
            tmp_path / "hook-fail-still-flushes.log"
        ).read_text(encoding="utf-8")
        assert len(lg3.logger._core.handlers) == 0
    finally:
        signal.signal(signal.SIGTERM, previous_sigterm)
        signal.signal(signal.SIGINT, previous_sigint)


def test_archive_retention_cleans_dead_pid_tmp_when_process_isolation_disabled(tmp_path):
    dead_pid = 9999998
    live_pid = os.getpid()
    old_ts = time.time() - 3600

    dead_tmp = tmp_path / f"nopid.2026-01-01_00-00-00.log.gz.tmp.{dead_pid}.12345"
    live_tmp = tmp_path / f"nopid.2026-01-01_00-00-00.log.gz.tmp.{live_pid}.12345"
    dead_tmp.write_bytes(b"stale-tmp")
    live_tmp.write_bytes(b"active-tmp")
    os.utime(dead_tmp, (old_ts, old_ts))
    os.utime(live_tmp, (old_ts, old_ts))

    lg = YydsLogger(
        "nopid",
        log_dir=str(tmp_path),
        process_isolation=False,
        rotation="100 B",
        retention="10 seconds",
        compression="gz",
        async_compression=False,
        enqueue=False,
        console_level="OFF",
    )
    try:
        for i in range(6):
            lg.info("x" * 60 + f" {i}")
    finally:
        lg.cleanup()

    assert not dead_tmp.exists()
    assert live_tmp.exists()


def test_datetime_microsecond_token_zoneinfo_and_negative_subminute_offsets():
    from datetime import timezone
    from zoneinfo import ZoneInfo
    from yyds_logger.yyds_loguru._datetime import datetime as lg_dt

    dt_utc = lg_dt(2026, 1, 1, 0, 0, 0, 500000, tzinfo=timezone.utc)
    assert f"{dt_utc:x}" == str(1767225600 * 1_000_000 + 500_000)

    dt_utc_999 = lg_dt(2026, 1, 1, 0, 0, 0, 999999, tzinfo=timezone.utc)
    assert f"{dt_utc_999:x}" == str(1767225600 * 1_000_000 + 999_999)

    dt_pre_epoch = lg_dt(1969, 12, 31, 23, 59, 59, 500000, tzinfo=timezone.utc)
    assert f"{dt_pre_epoch:x}" == "-500000"

    ny = ZoneInfo("America/New_York")
    dt_winter = lg_dt(2026, 1, 15, 12, 0, 0, 0, tzinfo=ny)
    dt_summer = lg_dt(2026, 7, 15, 12, 0, 0, 0, tzinfo=ny)
    assert f"{dt_winter:Z}" == "-05:00"
    assert f"{dt_winter:ZZ}" == "-0500"
    assert f"{dt_summer:Z}" == "-04:00"
    assert f"{dt_summer:ZZ}" == "-0400"

    dt_neg_30 = lg_dt(2026, 1, 1, 0, 0, 0, 0, tzinfo=timezone(timedelta(seconds=-30)))
    dt_neg_90 = lg_dt(2026, 1, 1, 0, 0, 0, 0, tzinfo=timezone(timedelta(seconds=-90)))
    assert f"{dt_neg_30:Z}" == "-00:00:30"
    assert f"{dt_neg_90:Z}" == "-00:01:30"


def test_logger_catch_supports_async_generators():
    from yyds_logger.yyds_loguru import create_logger

    buf = io.StringIO()
    lg = create_logger(register_atexit=False)
    hid = lg.add(buf, format="{message}")
    closed_flags = []

    @lg.catch(reraise=False)
    async def suppressed_agen():
        try:
            yield 1
            raise ValueError("agen-suppressed")
        finally:
            closed_flags.append("suppressed-closed")

    @lg.catch(reraise=True)
    async def reraised_agen():
        yield "a"
        raise RuntimeError("agen-reraised")

    @lg.catch(reraise=False)
    async def early_break_agen():
        try:
            yield 10
            yield 20
        finally:
            closed_flags.append("early-break-closed")

    async def scenario():
        items = [x async for x in suppressed_agen()]
        assert items == [1]

        seen_r = []
        with pytest.raises(RuntimeError, match="agen-reraised"):
            async for item in reraised_agen():
                seen_r.append(item)
        assert seen_r == ["a"]

        agen = early_break_agen()
        assert await agen.__anext__() == 10
        await agen.aclose()

    try:
        asyncio.run(scenario())
    finally:
        lg.remove(hid)

    output = buf.getvalue()
    assert "agen-suppressed" in output
    assert "agen-reraised" in output
    assert "GeneratorExit" not in output
    assert "suppressed-closed" in closed_flags
    assert "early-break-closed" in closed_flags


def test_logger_configure_cleans_up_partial_handlers_on_failure(tmp_path):
    from yyds_logger.yyds_loguru import create_logger

    lg = create_logger(register_atexit=False)
    with pytest.raises(ValueError, match="Cannot parse rotation"):
        lg.configure(
            handlers=[
                {"sink": str(tmp_path / "h1.log"), "enqueue": True, "queue_backend": "thread"},
                {"sink": str(tmp_path / "h2.log"), "rotation": "INVALID_ROTATION"},
            ]
        )
    assert lg._core.handlers == {}


def test_file_sink_bom_encoding_tracks_exact_file_size_across_rotations(tmp_path):
    from yyds_logger.yyds_loguru import create_logger

    for enc in ("utf-16", "utf-32", "utf-8-sig"):
        lg = create_logger(register_atexit=False)
        log_path = tmp_path / f"bom_{enc}.log"
        hid = lg.add(str(log_path), encoding=enc, rotation=160, format="{message}")
        sink = lg._core.handlers[hid]._sink
        try:
            for i in range(12):
                lg.info(f"msg-{i:02d}-abcd")
                sink._file.flush()
                assert sink._file_size == os.path.getsize(log_path), (
                    f"{enc} step {i}: tracked={sink._file_size} actual={os.path.getsize(log_path)}"
                )
        finally:
            lg.remove(hid)

        # Also test write_batch on BOM encoding.
        lg2 = create_logger(register_atexit=False)
        log_path2 = tmp_path / f"bom_batch_{enc}.log"
        hid2 = lg2.add(
            str(log_path2),
            encoding=enc,
            rotation=1024,
            enqueue=True,
            queue_backend="thread",
            format="{message}",
        )
        sink2 = lg2._core.handlers[hid2]._sink
        try:
            for i in range(8):
                lg2.info(f"batch-{i:02d}-xy")
            lg2.complete()
            sink2._file.flush()
            assert sink2._file_size == os.path.getsize(log_path2)
        finally:
            lg2.remove(hid2)


def test_run_in_worker_thread_start_failure_does_not_deadlock_subsequent_shutdown(
    tmp_path, monkeypatch
):
    async def scenario():
        lg = YydsLogger(
            "worker-start-fail",
            log_dir=str(tmp_path),
            console_level="OFF",
            enqueue=True,
            queue_backend="thread",
            compression=None,
            shutdown_timeout=1.0,
        )
        orig_start = threading.Thread.start
        fail_once = [True]

        def flaky_start(self):
            if self.name == "yyds-logger-shutdown" and fail_once[0]:
                fail_once[0] = False
                raise RuntimeError("can't start new thread")
            return orig_start(self)

        monkeypatch.setattr(threading.Thread, "start", flaky_start)
        lg.info("before-flaky-flush")
        with pytest.raises(RuntimeError, match="can't start new thread"):
            await lg.flush_async()

        # Subsequent shutdown must succeed immediately rather than timing out on an unset event.
        await lg.aclose()
        assert lg._cleanup_state == "closed"

    asyncio.run(scenario())
    assert "before-flaky-flush" in (tmp_path / "worker-start-fail.log").read_text(encoding="utf-8")


def test_logger_add_invalid_options_never_leaks_fd_or_creates_empty_file(tmp_path, monkeypatch):
    import gc
    import warnings
    from yyds_logger.yyds_loguru import create_logger
    from yyds_logger.yyds_loguru._handler import Handler

    lg = create_logger(register_atexit=False)
    leaked_path = tmp_path / "should_not_exist.log"

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        for bad_kwargs in (
            {"level": "NONEXISTENT_LEVEL"},
            {"format": "<badtag>{message}"},
            {"defer_format": True, "enqueue": False},
            {"overflow_policy": "invalid"},
            {"queue_size": 0},
        ):
            with pytest.raises((ValueError, TypeError)):
                lg.add(str(leaked_path), **bad_kwargs)
        assert not leaked_path.exists()

        # Simulate a late failure inside Handler.__init__ after FileSink has opened the file.
        late_path = tmp_path / "late_fail.log"
        orig_init = Handler.__init__

        def fail_handler_init(self, *args, **kwargs):
            raise RuntimeError("simulated late handler init failure")

        monkeypatch.setattr(Handler, "__init__", fail_handler_init)
        try:
            with pytest.raises(RuntimeError, match="simulated late handler init failure"):
                lg.add(str(late_path))
        finally:
            monkeypatch.setattr(Handler, "__init__", orig_init)

        gc.collect()
        resource_warnings = [w for w in caught if issubclass(w.category, ResourceWarning)]
        assert resource_warnings == []


def test_yyds_logger_supports_braces_in_log_dir_and_file_name_including_reconfigure_and_rotation(
    tmp_path,
):
    brace_dir = tmp_path / "env{prod}"
    lg = YydsLogger(
        "app{1}",
        log_dir=str(brace_dir),
        rotation="120 B",
        retention="1 day",
        compression="gz",
        async_compression=False,
        console_level="OFF",
        enqueue=False,
    )
    try:
        for i in range(6):
            lg.info("brace-entry-%d-" % i + "x" * 60)
        lg.reconfigure(file_level="DEBUG")
        lg.debug("after-brace-reconfigure")
    finally:
        lg.cleanup()

    log_file = brace_dir / "app{1}.log"
    assert log_file.exists()
    assert "after-brace-reconfigure" in log_file.read_text(encoding="utf-8")
    assert any(p.name.endswith(".gz") for p in brace_dir.iterdir())


def test_syntax_highlighter_handles_indentation_error_surrogates_and_templates():
    from yyds_logger.yyds_loguru._better_exceptions import SyntaxHighlighter

    sh = SyntaxHighlighter()
    for bad_src in ("  x = 1\n y = 2", "    x = 1\n  y = 2", "x = '\ud800'"):
        out = sh.highlight(bad_src)
        assert isinstance(out, str)


def test_get_ctime_falls_back_on_corrupted_xattr(tmp_path):
    from yyds_logger.yyds_loguru._ctime_functions import get_ctime

    f = tmp_path / "corrupt_xattr.log"
    f.write_text("hi", encoding="utf-8")
    if hasattr(os, "setxattr"):
        try:
            os.setxattr(str(f), b"user.loguru_crtime", b"corrupted")
        except OSError:
            pytest.skip("Filesystem does not support user xattrs")
    ctime = get_ctime(str(f))
    assert isinstance(ctime, float) and ctime > 0


def test_logger_parse_rejects_non_positive_chunk_and_remove_all_stops_remaining_handlers():
    from yyds_logger.yyds_loguru import create_logger

    lg = create_logger(register_atexit=False)
    for bad_chunk in (0, -1, False, True):
        with pytest.raises(ValueError, match="chunk"):
            list(lg.parse(io.StringIO("a\n"), r"(?P<v>a)", chunk=bad_chunk))

    stopped = []

    class FailingStopStream:
        def write(self, msg):
            pass

        def stop(self):
            stopped.append("first")
            raise RuntimeError("first-stop-failed")

    class GoodStopStream:
        def write(self, msg):
            pass

        def stop(self):
            stopped.append("second")

    lg.add(FailingStopStream(), format="{message}")
    lg.add(GoodStopStream(), format="{message}")
    with pytest.raises(RuntimeError, match="first-stop-failed"):
        lg.remove()
    assert stopped == ["first", "second"]
    assert lg._core.handlers == {}


@pytest.mark.skipif(
    not hasattr(os, "fork") or not os.path.isdir("/proc/self/fd"),
    reason="POSIX fork and /proc/self/fd required",
)
def test_fork_child_cleanup_closes_inherited_file_fd_without_process_isolation(tmp_path):
    repo_root = str(Path(__file__).resolve().parents[1])
    log_path = tmp_path / "fork_nopid.log"
    code = f"""
import os
from yyds_logger import YydsLogger

def open_log_fds(target):
    target = os.path.abspath(target)
    found = []
    for fd_name in os.listdir("/proc/self/fd"):
        try:
            if os.readlink(f"/proc/self/fd/{{fd_name}}") == target:
                found.append(int(fd_name))
        except OSError:
            pass
    return found

lg = YydsLogger(
    "fork_nopid",
    log_dir={str(tmp_path)!r},
    process_isolation=False,
    console_level="OFF",
    enqueue=True,
    queue_backend="thread",
    compression=None,
)
lg.info("parent-entry")
lg.flush()
pid = os.fork()
if pid == 0:
    before = open_log_fds({str(log_path)!r})
    assert before, "expected inherited parent log fd before cleanup"
    lg.cleanup()
    after = open_log_fds({str(log_path)!r})
    assert after == [], f"leaked inherited log fd after cleanup: {{after}}"
    os._exit(0)
_, status = os.waitpid(pid, 0)
assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0, status
lg.cleanup()
"""
    env = {**os.environ, "PYTHONPATH": repo_root}
    result = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        env=env,
        timeout=20,
    )
    assert result.returncode == 0, f"stdout={result.stdout}\nstderr={result.stderr}"
    assert "parent-entry" in log_path.read_text(encoding="utf-8")


def test_health_checker_ignores_concurrent_enoent_and_warns_on_permission_error(
    tmp_path, monkeypatch
):
    ghost = tmp_path / "ghost.log"
    denied = tmp_path / "denied.log"
    alive = tmp_path / "alive.log"
    ghost.write_text("gone", encoding="utf-8")
    denied.write_text("locked", encoding="utf-8")
    alive.write_text("ok-data", encoding="utf-8")

    orig_scandir = os.scandir

    class FakeEntry:
        def __init__(self, real):
            self._real = real
            self.name = real.name
            self.path = real.path

        def is_file(self, **kwargs):
            return True

        def stat(self, **kwargs):
            if self.name == "ghost.log":
                raise FileNotFoundError(self.path)
            if self.name == "denied.log":
                raise PermissionError(self.path)
            return self._real.stat(**kwargs)

    class FakeScandirCtx:
        def __init__(self, inner):
            self._inner = inner

        def __enter__(self):
            return [FakeEntry(e) for e in self._inner.__enter__()]

        def __exit__(self, *args):
            return self._inner.__exit__(*args)

    monkeypatch.setattr(os, "scandir", lambda p: FakeScandirCtx(orig_scandir(p)))
    checker = LogHealthChecker(language="en")

    # 1. With denied.log present: ghost.log is silently skipped (not counted, not warned),
    #    denied.log produces one warning (and is not counted), alive.log is counted.
    res = checker.check_health(tmp_path)
    assert res["metrics"]["log_files_count"] == 1
    assert res["status"] == "warning"
    assert len(res["warnings"]) == 1
    assert "denied.log" in res["warnings"][0]

    # 2. Removing denied.log leaves only ghost.log (ENOENT race) + alive.log -> healthy!
    denied.unlink()
    res2 = checker.check_health(tmp_path)
    assert res2["metrics"]["log_files_count"] == 1
    assert res2["status"] == "healthy"
    assert res2["warnings"] == []
