#!/usr/bin/env python
# -*- coding:utf-8 -*-

# Author: zhibo.wang
# E-mail: gm.zhibo.wang@gmail.com
# Date  : 2025-01-03
# Desc  : Enhanced Logger with Loguru (with async support) + Language Option

import gc
import os
import re
import sys
import time
import logging
import asyncio
import math
import traceback

from typing import TYPE_CHECKING, Optional, Dict, Any, List, Tuple, Union

from contextvars import ContextVar
from datetime import datetime, timedelta
import threading
import weakref
from time import monotonic
from dataclasses import dataclass

from .yyds_loguru import create_logger
from .i18n import LANG_MAP, get_message

if TYPE_CHECKING:
    from .yyds_loguru import Record


def _is_pid_alive(pid: int) -> bool:
    """Best-effort check whether ``pid`` currently exists in the OS process table."""
    if pid <= 0:
        return False
    if pid == os.getpid():
        return True
    if os.name == "nt":
        try:
            import ctypes

            kernel32 = getattr(ctypes, "windll", None)
            if kernel32 is None:
                return True
            process_query_limited_info = 0x1000
            still_active = 259
            handle = kernel32.kernel32.OpenProcess(process_query_limited_info, False, pid)
            if not handle:
                err = kernel32.kernel32.GetLastError()
                return err != 87  # ERROR_INVALID_PARAMETER -> PID does not exist
            try:
                exit_code = ctypes.c_ulong()
                if kernel32.kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                    return exit_code.value == still_active
                return True
            finally:
                kernel32.kernel32.CloseHandle(handle)
        except Exception:
            return True
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return True


def _finalize_logger_resources(
    logger_ref: "weakref.ReferenceType[YydsLogger]",
    state: Dict[str, Any],
) -> None:
    """Drain and stop logger resources on GC or process exit without pinning ``self``."""
    instance = logger_ref()
    if instance is not None:
        try:
            instance.cleanup()
        except BaseException:
            pass
        return

    try:
        if state.get("exception_hook_state") is not None:
            restore_exc: Any = state.get("restore_exception_state_fn")
            if restore_exc is None:
                from .lifecycle import restore_exception_hook_state

                restore_exc = restore_exception_hook_state
            restore_exc(state.get("exception_hook_state"))
            state["exception_hook_state"] = None
    except BaseException:
        pass

    try:
        if state.get("std_logging_state") is not None:
            restore_std: Any = state.get("restore_std_state_fn")
            if restore_std is None:
                from .stdlib_bridge import restore_std_logging_state

                restore_std = restore_std_logging_state
            state["std_logging_state"] = restore_std(
                state.get("std_logging_state"), strict=False
            )
    except BaseException:
        pass

    try:
        if state.get("signal_state") is not None:
            restore_sig: Any = state.get("restore_signal_state_fn")
            if restore_sig is None:
                from .lifecycle import restore_signal_handler_state

                restore_sig = restore_signal_handler_state
            restore_sig(state.get("signal_state"), strict=False)
            state["signal_state"] = None
    except BaseException:
        pass

    raw_logger = state.get("raw_logger")
    shutdown_timeout = state.get("shutdown_timeout")
    if raw_logger is None:
        return
    try:
        core = raw_logger._core
        handlers = list(getattr(core, "handlers", {}).values())
        if not handlers:
            return
        deadline = None if shutdown_timeout is None else monotonic() + float(shutdown_timeout)
        has_enqueue = any(getattr(h, "_enqueue", False) for h in handlers)
        has_mp = any(
            getattr(h, "_enqueue", False) and getattr(h, "_queue_backend", None) == "multiprocessing"
            for h in handlers
        )
        if has_enqueue:
            for handler in handlers:
                if getattr(handler, "_enqueue", False) and getattr(handler, "writer_alive", False):
                    try:
                        rem = None if deadline is None else max(0.0, deadline - monotonic())
                        if rem is None:
                            handler.complete_queue()
                        else:
                            handler.complete_queue(timeout=rem)
                    except Exception:
                        pass
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                tasks = []
                for handler in handlers:
                    try:
                        tasks.extend(handler.tasks_to_complete())
                    except Exception:
                        pass
                if tasks:
                    async def _drain():
                        for task in tasks:
                            if deadline is None:
                                await task
                            else:
                                await asyncio.wait_for(
                                    task, timeout=max(0.0, deadline - monotonic())
                                )

                    try:
                        asyncio.run(_drain())
                    except Exception:
                        pass
        rem = None if deadline is None else max(0.0, deadline - monotonic())
        if deadline is None:
            raw_logger.remove()
        else:
            raw_logger.remove(timeout=rem)
        if has_mp:
            gc.collect()
    except BaseException:
        pass


@dataclass(frozen=True)
class LoggerConfig:
    """Immutable snapshot of the effective logger configuration."""

    file_name: str
    log_dir: str
    max_size: int
    retention: str
    language: str
    custom_format: Optional[str]
    compression: Optional[str]
    enable_stats: bool
    env: str
    enqueue: bool
    diagnose: bool
    backtrace: bool
    serialize: bool
    console_serialize: bool
    console_level: Optional[Union[str, int, bool]]
    file_level: Optional[Union[str, int]]
    queue_size: Optional[int]
    overflow_policy: str
    queue_timeout: Optional[float]
    process_isolation: bool
    queue_backend: str
    shutdown_timeout: Optional[float]
    defer_format: bool = False
    rotation: Optional[Any] = None
    watch: bool = False
    async_compression: Optional[bool] = None
    console_enqueue: bool = False


class YydsLogger:
    """
    基于 Loguru 的增强日志记录器，具有以下功能：
    - 自定义日志格式
    - 日志轮转和保留策略
    - 上下文信息管理(如 request_id)
    - 装饰器用于记录函数调用和执行时间，支持同步/异步函数
    - 自定义日志级别(避免与 Loguru 预定义的冲突)
    - 统一异常处理

    新增：
    - 可指定语言(中文/英文)，默认中文
    - 支持按文件大小轮转日志
    - 支持自定义日志格式
    - 支持自定义压缩格式
    - 支持自定义文件命名模式
    """

    _global_resource_lock = threading.RLock()
    _global_resource_owners: Dict[str, weakref.ReferenceType] = {}
    _process_isolated_instances: weakref.WeakSet = weakref.WeakSet()
    _live_instances: weakref.WeakSet = weakref.WeakSet()
    _process_isolated_registry_lock = threading.Lock()
    _process_isolated_at_fork_registered = False
    _class_fork_locks_registered = False
    _STANDARD_STAT_BUCKETS = {
        "ERROR": "error",
        "CRITICAL": "error",
        "WARNING": "warning",
        "INFO": "info",
        "SUCCESS": "info",
        "DEBUG": "debug",
        "TRACE": "debug",
    }
    _cleanup_owner_thread_id: Optional[int]
    _cleanup_error: Optional[BaseException]
    _active_shutdown_deadline: Optional[float]
    _signal_cleanup_error: Optional[BaseException]
    _last_good_config: Optional[Dict[str, Any]]
    _console_level_no: float
    _file_level_no: float
    _min_level_no: float
    _CONFIG_FIELDS = (
        "log_dir", "max_size", "rotation", "retention", "custom_format", "language", "enable_stats",
        "compression", "async_compression", "watch", "serialize", "console_serialize",
        "console_enqueue", "console_level", "file_level", "queue_size",
        "overflow_policy", "queue_timeout", "queue_backend", "shutdown_timeout",
        "defer_format",
        "process_isolation", "_process_file_name",
        "enqueue", "diagnose", "backtrace",
    )
    _RECONFIGURABLE_FIELDS = (
        frozenset(_CONFIG_FIELDS) - {"_process_file_name"}
    ) | {"enable_stats"}


    def __init__(
        self,
        file_name: str,                         # 日志文件基准名（用于区分同目录下不同日志器的日志文件以实现安全隔离操作）
        log_dir: Union[str, os.PathLike] = 'logs',  # 日志保存目录（初始化时固化为绝对路径）
        max_size: int = 10,                    # 单个文件最大大小（单位：MB）
        retention: str = '7 days',             # 日志保留策略
        language: str = 'zh',                  # 语言选项，默认为中文
        custom_format: Optional[str] = None,   # 新增：自定义日志格式
        compression: Optional[str] = "gz",     # 压缩格式；None 表示不压缩
        enable_stats: bool = False,            # 新增：是否启用日志统计
        env: str = 'prod',                     # 运行环境：'dev'/'prod'
        enqueue: Optional[bool] = None,        # 新增：显式覆盖 enqueue
        diagnose: Optional[bool] = None,       # 新增：显式覆盖 diagnose
        backtrace: Optional[bool] = None,      # 新增：显式覆盖 backtrace
        serialize: bool = False,               # 新增：文件输出 JSON 结构化日志
        console_serialize: bool = False,       # 新增：控制台输出 JSON 结构化日志
        console_level: Optional[Union[str, int, bool]] = None,   # 新增：控制台独立级别（False/'OFF' 关闭控制台）
        file_level: Optional[Union[str, int]] = None,      # 新增：主文件独立级别
        queue_size: Optional[int] = 10000,     # 本地 enqueue 队列容量；None 表示无界队列
        overflow_policy: str = "block",       # block 或 drop
        queue_timeout: Optional[float] = 1.0,  # block 策略的最大等待时间
        process_isolation: bool = False,       # 多进程时将文件名隔离到 PID
        queue_backend: str = "auto",          # auto / multiprocessing / thread
        shutdown_timeout: Optional[float] = 30.0, # 队列控制/writer join 的单次等待上限
        defer_format: bool = False,            # 在线程队列 writer 侧执行格式化/序列化
        rotation: Optional[Any] = None,        # 显式轮转策略（如 '00:00'/'1 day'/'50 MB'）；None 时使用 max_size MB
        watch: bool = False,                   # 检测外部 logrotate 移动/删除日志文件并自动重建
        async_compression: Optional[bool] = None,  # 轮转后异步后台压缩与清理；None 时跟随 enqueue
        console_enqueue: bool = False,         # 控制台输出是否走异步线程队列（适合容器 stdout 采集）
    ) -> None:
        """
        初始化日志记录器。

        Args:
            file_name (str): 日志文件名称(主日志文件前缀)。
            log_dir (str): 日志文件目录。
            max_size (int): 日志文件大小(MB)超过时进行轮转。
            retention (str): 日志保留策略。
            language (str): 'zh' 或 'en'，表示日志输出语言，默认为中文。
            env (str): 'dev'/'prod'。生产环境默认关闭 diagnose/backtrace
                以避免泄漏变量值并降低开销，同时保持 enqueue=True 的异步文件写入。
            enqueue/diagnose/backtrace (bool, optional): 显式覆盖对应行为。
            serialize (bool): 文件输出 JSON 结构化日志（便于 ELK/Loki/Datadog 采集）。
            console_serialize (bool): 控制台输出 JSON 结构化日志。
            console_level/file_level (str): 控制台和主文件的独立级别。
            queue_backend (str): enqueue 队列实现。"auto" 默认使用本地线程队列；
                只有明确需要跨进程共享队列时才应选择 "multiprocessing"。
            shutdown_timeout (float, optional): 队列控制或 writer join 的单次最大等待秒数。
            defer_format (bool): 在线程 enqueue 队列的 writer 侧执行格式化、异常渲染和
                JSON 序列化，降低调用线程延迟；仅适用于 ``enqueue=True`` 且
                ``queue_backend="thread"`` 的文件 sink。
        """
        if not isinstance(file_name, str) or not file_name.strip():
            raise ValueError(get_message(language, "ERR_FILE_NAME"))
        if (
            file_name in {".", ".."}
            or os.path.basename(file_name) != file_name
            or "/" in file_name
            or "\\" in file_name
            or "\x00" in file_name
        ):
            raise ValueError(get_message(language, "ERR_FILE_NAME"))
        self.file_name = file_name
        self._config_lock = threading.RLock()
        self.log_dir = os.path.abspath(os.fspath(log_dir))
        self.max_size = max_size
        self.rotation = rotation
        self.retention = retention
        self.watch = bool(watch)
        self.async_compression = None if async_compression is None else bool(async_compression)
        self.console_enqueue = bool(console_enqueue)
        
        # 保存新增的参数为实例属性
        self.custom_format = custom_format
        self.serialize = bool(serialize)
        self.console_serialize = bool(console_serialize)
        self.console_level = console_level
        self.file_level = file_level
        self.defer_format = bool(defer_format)
        if queue_size is not None:
            if isinstance(queue_size, bool) or not isinstance(queue_size, int) or queue_size <= 0:
                raise TypeError(get_message(language, "ERR_QUEUE_SIZE"))
        self.queue_size = queue_size
        self.overflow_policy = str(overflow_policy).strip().lower()
        if isinstance(queue_timeout, bool):
            raise ValueError(get_message(language, "ERR_QUEUE_TIMEOUT"))
        try:
            self.queue_timeout = None if queue_timeout is None else float(queue_timeout)
        except (TypeError, ValueError) as exc:
            raise ValueError(get_message(language, "ERR_QUEUE_TIMEOUT")) from exc
        if self.overflow_policy not in {"block", "drop"}:
            raise ValueError(get_message(language, "ERR_OVERFLOW_POLICY"))
        if self.queue_timeout is not None and (
            self.queue_timeout < 0 or not math.isfinite(self.queue_timeout)
        ):
            raise ValueError(get_message(language, "ERR_QUEUE_TIMEOUT"))
        if isinstance(shutdown_timeout, bool):
            raise ValueError(get_message(language, "ERR_SHUTDOWN_TIMEOUT"))
        try:
            self.shutdown_timeout = (
                None if shutdown_timeout is None else float(shutdown_timeout)
            )
        except (TypeError, ValueError) as exc:
            raise ValueError(get_message(language, "ERR_SHUTDOWN_TIMEOUT")) from exc
        if self.shutdown_timeout is not None and (
            self.shutdown_timeout <= 0 or not math.isfinite(self.shutdown_timeout)
        ):
            raise ValueError(get_message(language, "ERR_SHUTDOWN_TIMEOUT"))
        self.process_isolation = bool(process_isolation)
        requested_queue_backend = str(queue_backend).strip().lower()
        if requested_queue_backend == "auto":
            self.queue_backend = "thread"
        elif requested_queue_backend in {"multiprocessing", "thread"}:
            self.queue_backend = requested_queue_backend
        else:
            raise ValueError(get_message(language, "ERR_QUEUE_BACKEND"))
        self._process_file_name = (
            f"{file_name}.pid{os.getpid()}"
            if self.process_isolation else file_name
        )
        self.compression = compression
        # 级别号缓存与统计相关阈值
        self._level_no_cache: Dict[str, int] = {}
        self.enable_stats = enable_stats
        self._stats_ready = False
        self._stats_active = False
        self._handler_ids: List[int] = []
        self._failed_handler_stops: List[Any] = []
        self._dropped_messages_total = 0
        self._serialization_errors_total = 0
        self._sink_errors_total = 0
        self._drop_reasons_total = {
            "overflow": 0,
            "block_timeout": 0,
            "serialization": 0,
        }
        self._removed_default_handler = False
        self._cleaned_up = False
        self._cleanup_state = "open"
        self._cleanup_event = threading.Event()
        self._cleanup_event.set()
        self._cleanup_owner_thread_id = None
        self._cleanup_error = None
        self._active_shutdown_deadline = None
        self._shutdown_worker_done: Optional[threading.Event] = None
        self._cleanup_async_waiters: List[Tuple[asyncio.AbstractEventLoop, asyncio.Future]] = []
        self._health_checker: Optional[Any] = None
        self._health_checker_lang: Optional[str] = None
        self._exception_hook = None
        self._threading_exception_hook = None
        self._prev_excepthook = None
        self._std_logging_state = None
        self._prev_signal_handlers: Dict[Any, Any] = {}
        self._signal_handlers: Dict[Any, Any] = {}
        self._signal_cleanup_event = threading.Event()
        self._signal_cleanup_stop = threading.Event()
        self._signal_cleanup_thread = None
        self._signal_cleanup_default_signal = None
        self._signal_cleanup_error = None
        self._prev_threading_excepthook = None
        self._restore_exception_fn: Optional[Any] = None
        self._restore_std_logging_fn: Optional[Any] = None
        self._restore_signal_fn: Optional[Any] = None

        # 语言选项
        self.language = str(language).strip().lower()

        # 定义上下文变量，用于存储 request_id
        self.request_id_var = ContextVar("request_id", default="-")

        # 使用 patch 确保每条日志记录都包含 'request_id'
        self._raw_logger = create_logger(stderr=False, register_atexit=False)
        self.logger = self._raw_logger.patch(self._patch_record)
        # 缓存常用的 opt(depth=1/2)，减少热路径对象创建开销
        self._logger_d1 = self.logger.opt(depth=1)
        self._logger_d2 = self.logger.opt(depth=2)

        # 解析运行环境；显式 enqueue/diagnose/backtrace 可覆盖环境默认值。
        self.env = str(env).strip().lower()
        if self.env in {"development", "debug", "test"}:
            self.env = "dev"
        elif self.env in {"production", "release"}:
            self.env = "prod"
        elif self.env not in {"dev", "prod"}:
            raise ValueError(get_message(language, "ERR_ENV"))
        is_prod = self.env == "prod"
        # 生产环境关闭诊断/回溯，但仍以 enqueue=True 使用异步文件写入。
        default_enqueue, default_diagnose, default_backtrace = True, (not is_prod), (not is_prod)

        self.enqueue = default_enqueue if enqueue is None else bool(enqueue)
        self.diagnose = default_diagnose if diagnose is None else bool(diagnose)
        self.backtrace = default_backtrace if backtrace is None else bool(backtrace)

        # 级别号缓存：用于热路径门控。
        self._info_level_no = self._safe_level_no("INFO")
        self._refresh_sink_level_nos()
        # 初始化 Logger 配置
        self.configure_logger()

        self._stats_lock = threading.Lock()
        self._stats = {
            'total': 0,
            'error': 0,
            'warning': 0,
            'info': 0,
            'debug': 0,
        }
        self._stats_start_time = datetime.now()
        self._stats_ready = True
        self._stats_active = bool(self.enable_stats)
        # 使用 weakref.finalize 确保进程退出与 GC 时自动清理队列与句柄，同时避免 atexit 强引用泄漏
        self._finalizer_state: Dict[str, Any] = {
            "raw_logger": self._raw_logger,
            "shutdown_timeout": self.shutdown_timeout,
            "std_logging_state": None,
            "exception_hook_state": None,
            "signal_state": None,
        }
        self._finalizer = weakref.finalize(
            self,
            _finalize_logger_resources,
            weakref.ref(self),
            self._finalizer_state,
        )
        self._ensure_class_fork_locks_registered()
        self._sync_process_isolation_registration()

        self._instance_counted = False

    @classmethod
    def _ensure_class_fork_locks_registered(cls) -> None:
        if not hasattr(os, "register_at_fork") or cls._class_fork_locks_registered:
            return
        with cls._process_isolated_registry_lock:
            if not cls._class_fork_locks_registered:
                def _before_fork() -> None:
                    cls._process_isolated_registry_lock.acquire()
                    cls._global_resource_lock.acquire()

                def _after_fork() -> None:
                    try:
                        cls._global_resource_lock.release()
                    finally:
                        cls._process_isolated_registry_lock.release()

                os.register_at_fork(
                    before=_before_fork,
                    after_in_parent=_after_fork,
                    after_in_child=_after_fork,
                )
                cls._class_fork_locks_registered = True

    def _sync_process_isolation_registration(self) -> None:
        """Keep the child-fork registry synchronized with ``self.process_isolation``."""
        if not hasattr(os, "register_at_fork"):
            return
        cls = type(self)
        with cls._process_isolated_registry_lock:
            cls._live_instances.add(self)
            if self.process_isolation:
                cls._process_isolated_instances.add(self)
            else:
                cls._process_isolated_instances.discard(self)
            if not cls._process_isolated_at_fork_registered:
                os.register_at_fork(after_in_child=cls._reset_process_isolated_loggers_after_fork)
                cls._process_isolated_at_fork_registered = True

    def _register_process_isolated_instance(self) -> None:
        """Register one lightweight child-fork hook for PID-isolated loggers."""
        self._sync_process_isolation_registration()

    @classmethod
    def _reset_process_isolated_loggers_after_fork(cls) -> None:
        """Recreate PID-isolated engines and sanitize instance locks in a forked child.

        This callback deliberately avoids inherited instance locks: a parent
        thread may have held one at fork time.  The embedded engine is rebuilt
        instead of attempting to stop queues whose writer threads only exist
        in the parent process.
        """
        isolated = set(cls._process_isolated_instances)
        for instance in isolated:
            instance._reset_after_fork()
        for instance in list(cls._live_instances):
            if instance not in isolated:
                instance._reset_locks_after_fork()

    def _reset_locks_after_fork(self) -> None:
        """Refresh process-local locks in a forked child when process_isolation is False."""
        if getattr(self, "_cleanup_state", "open") != "open":
            return
        self._config_lock = threading.RLock()
        self._stats_lock = threading.Lock()
        self._cleanup_event = threading.Event()
        self._cleanup_event.set()
        self._cleanup_owner_thread_id = None
        self._cleanup_error = None
        self._active_shutdown_deadline = None
        self._shutdown_worker_done = None
        self._cleanup_async_waiters = []
        self._health_checker = None
        self._health_checker_lang = None
        self._signal_cleanup_event = threading.Event()
        self._signal_cleanup_stop = threading.Event()
        self._signal_cleanup_thread = None
        self._signal_cleanup_default_signal = None
        self._signal_cleanup_error = None
        if self._signal_handlers:
            from .lifecycle import _start_signal_cleanup_worker

            try:
                _start_signal_cleanup_worker(self)
            except Exception as exc:
                self._signal_cleanup_error = exc

    def _reset_after_fork(self) -> None:
        """Replace parent-owned sinks with fresh child-local PID sinks."""
        if getattr(self, "_cleanup_state", "open") != "open" or not self.process_isolation:
            return

        self._config_lock = threading.RLock()
        self._stats_lock = threading.Lock()
        self._stats_ready = False
        self._stats_active = False
        self._stats = {
            "total": 0,
            "error": 0,
            "warning": 0,
            "info": 0,
            "debug": 0,
        }
        self._stats_start_time = datetime.now()
        self._process_file_name = f"{self.file_name}.pid{os.getpid()}"
        self._handler_ids = []
        inherited_failed = list(self._failed_handler_stops)
        self._failed_handler_stops = []
        self._dropped_messages_total = 0
        self._serialization_errors_total = 0
        self._sink_errors_total = 0
        self._drop_reasons_total = {
            "overflow": 0,
            "block_timeout": 0,
            "serialization": 0,
        }
        self._removed_default_handler = False
        self._level_no_cache = {}
        self._last_good_config = None
        self._cleanup_event = threading.Event()
        self._cleanup_event.set()
        self._cleanup_owner_thread_id = None
        self._cleanup_error = None
        self._active_shutdown_deadline = None
        self._shutdown_worker_done = None
        self._cleanup_async_waiters = []
        self._health_checker = None
        self._health_checker_lang = None
        self._signal_cleanup_event = threading.Event()
        self._signal_cleanup_stop = threading.Event()
        self._signal_cleanup_thread = None
        self._signal_cleanup_default_signal = None
        self._signal_cleanup_error = None
        if self._signal_handlers:
            # Signal callbacks are inherited across fork, but their parent
            # worker thread is not. Recreate only the local notifier; the
            # already-installed callbacks read the refreshed event from the
            # logger instance.
            from .lifecycle import _start_signal_cleanup_worker

            try:
                _start_signal_cleanup_worker(self)
            except Exception as exc:
                self._signal_cleanup_error = exc

        # Do not stop inherited handlers: their queue writers belong to the
        # parent process.  Instead, discard their inherited FDs safely (without
        # flushing parent stdio buffers) and reset the Core's handler map in
        # place, preserving custom levels and pre-fork bound/contextualized
        # handles while leaving zero leaked parent FDs in the child.
        core = self._raw_logger._core
        inherited_handlers = list(core.handlers.values())
        inherited_handlers.extend(inherited_failed)
        core.handlers = {}
        core.handlers_count = 0
        core.min_level = float("inf")
        core.thread_locals = threading.local()
        for inherited in inherited_handlers:
            discard = getattr(inherited, "_discard_after_fork", None)
            if callable(discard):
                try:
                    discard()
                except Exception:
                    pass
        self._logger_d1 = self.logger.opt(depth=1)
        self._logger_d2 = self.logger.opt(depth=2)
        self._finalizer_state["raw_logger"] = self._raw_logger
        self._finalizer_state["shutdown_timeout"] = self.shutdown_timeout
        self._info_level_no = self._safe_level_no("INFO")
        self._refresh_sink_level_nos()

        try:
            self._configure_logger(_install_fallback=True)
        except Exception as exc:
            # ``_configure_logger(_install_fallback=True)`` already installs
            # its stderr fallback when a runtime resource fails.
            # Keep the logger open so fallback stderr logging remains usable.
            self._cleanup_error = exc
        finally:
            self._stats_ready = True
            self._stats_active = bool(self.enable_stats)

    def _patch_record(self, record: "Record") -> None:
        """Inject request context and collect stats for every logger entry point."""
        extra = record["extra"]
        if "request_id" not in extra:
            extra["request_id"] = self.request_id_var.get() or "-"
        if self._stats_active:
            self._update_stats(record["level"].name, record["level"].no, _prechecked=True)

    def _claim_global_resource(self, resource: str) -> None:
        """Prevent multiple instances from silently overwriting process-wide hooks."""
        with self._global_resource_lock:
            owner_ref = self._global_resource_owners.get(resource)
            owner = owner_ref() if owner_ref is not None else None
            if owner is not None and owner is not self:
                raise RuntimeError(
                    get_message(self.language, "ERR_GLOBAL_RESOURCE", resource=resource)
                )
            self._global_resource_owners[resource] = weakref.ref(self)

    def _release_global_resource(self, resource: str) -> None:
        with self._global_resource_lock:
            owner_ref = self._global_resource_owners.get(resource)
            if owner_ref is not None and owner_ref() is self:
                self._global_resource_owners.pop(resource, None)

    def _ensure_open(self) -> None:
        if getattr(self, "_cleanup_state", "open") != "open":
            raise RuntimeError(self._msg("ERR_LOGGER_CLOSED"))

    def _config_snapshot(self) -> Dict[str, Any]:
        return {name: getattr(self, name) for name in self._CONFIG_FIELDS}

    @property
    def config(self) -> LoggerConfig:
        """Return an immutable snapshot of all effective public settings."""
        with self._config_lock:
            return LoggerConfig(
                file_name=self.file_name,
                log_dir=self.log_dir,
                max_size=self.max_size,
                retention=self.retention,
                language=self.language,
                custom_format=self.custom_format,
                compression=self.compression,
                enable_stats=bool(self.enable_stats),
                env=self.env,
                enqueue=bool(self.enqueue),
                diagnose=bool(self.diagnose),
                backtrace=bool(self.backtrace),
                serialize=bool(self.serialize),
                console_serialize=bool(self.console_serialize),
                console_level=self.console_level,
                file_level=self.file_level,
                queue_size=self.queue_size,
                overflow_policy=self.overflow_policy,
                queue_timeout=self.queue_timeout,
                process_isolation=bool(self.process_isolation),
                queue_backend=self.queue_backend,
                shutdown_timeout=self.shutdown_timeout,
                defer_format=bool(self.defer_format),
                rotation=self.rotation,
                watch=bool(self.watch),
                async_compression=self.async_compression,
                console_enqueue=bool(self.console_enqueue),
            )

    def reconfigure(self, **changes: Any) -> LoggerConfig:
        """Validate and atomically apply a set of configuration changes."""
        unknown = sorted(set(changes) - self._RECONFIGURABLE_FIELDS)
        if unknown:
            raise TypeError(self._msg("ERR_RECONFIGURE_FIELDS", fields=", ".join(unknown)))

        with self._config_lock:
            self._ensure_open()
            normalized = dict(changes)
            if "log_dir" in normalized:
                normalized["log_dir"] = os.path.abspath(os.fspath(normalized["log_dir"]))
            if "language" in normalized:
                normalized["language"] = str(normalized["language"]).strip().lower()
            if "overflow_policy" in normalized:
                normalized["overflow_policy"] = str(normalized["overflow_policy"]).strip().lower()
            if "queue_backend" in normalized:
                backend = str(normalized["queue_backend"]).strip().lower()
                normalized["queue_backend"] = "thread" if backend == "auto" else backend
            for name in ("queue_timeout", "shutdown_timeout"):
                if name in normalized and normalized[name] is not None:
                    if isinstance(normalized[name], bool):
                        key = "ERR_QUEUE_TIMEOUT" if name == "queue_timeout" else "ERR_SHUTDOWN_TIMEOUT"
                        raise ValueError(self._msg(key))
                    try:
                        normalized[name] = float(normalized[name])
                    except (TypeError, ValueError) as exc:
                        key = "ERR_QUEUE_TIMEOUT" if name == "queue_timeout" else "ERR_SHUTDOWN_TIMEOUT"
                        raise ValueError(self._msg(key)) from exc
            for name in (
                "serialize",
                "console_serialize",
                "console_enqueue",
                "process_isolation",
                "enqueue",
                "diagnose",
                "backtrace",
                "enable_stats",
                "defer_format",
                "watch",
            ):
                if name in normalized:
                    normalized[name] = bool(normalized[name])
            if "async_compression" in normalized and normalized["async_compression"] is not None:
                normalized["async_compression"] = bool(normalized["async_compression"])

            # Validate against a candidate snapshot before mutating ``self`` so
            # concurrent readers never observe invalid/uncommitted fields.
            candidate = self._config_snapshot()
            candidate.update(normalized)
            if "process_isolation" in normalized:
                candidate["_process_file_name"] = (
                    f"{self.file_name}.pid{os.getpid()}"
                    if candidate["process_isolation"] else self.file_name
                )
            self._validate_config_values(candidate)

            for name, value in normalized.items():
                setattr(self, name, value)
            if "enable_stats" in normalized:
                self._stats_active = bool(self._stats_ready and self.enable_stats)
            if "process_isolation" in normalized:
                self._process_file_name = candidate["_process_file_name"]
            if "language" in normalized:
                self._health_checker = None
                self._health_checker_lang = None
            self._configure_logger()
            self._sync_process_isolation_registration()
            self._finalizer_state["shutdown_timeout"] = self.shutdown_timeout
            return self.config

    def _restore_config(self, snapshot: Dict[str, Any]) -> None:
        for name, value in snapshot.items():
            setattr(self, name, value)
        self._stats_active = bool(self._stats_ready and self.enable_stats)
        self._refresh_sink_level_nos()
        self._sync_process_isolation_registration()
        self._finalizer_state["shutdown_timeout"] = self.shutdown_timeout

    def _lookup_level_no(self, name: Any) -> Optional[int]:
        """Resolve a level name or integer to its numeric value, or None if unknown."""
        if isinstance(name, bool):
            return None
        if isinstance(name, int):
            return name if name >= 0 else None
        if not isinstance(name, str):
            return None
        cache = self._level_no_cache
        cached = cache.get(name)
        if cached is not None:
            return cached
        raw_lookup = self.logger._core.levels_lookup
        entry = raw_lookup.get(name)
        if entry is not None:
            no = int(entry[2])
            cache[name] = no
            return no
        upper = name.strip().upper()
        entry = raw_lookup.get(upper)
        if entry is not None:
            no = int(entry[2])
            cache[name] = no
            return no
        try:
            no = int(self.logger.level(name).no)
            cache[name] = no
            return no
        except Exception:
            if upper != name:
                try:
                    no = int(self.logger.level(upper).no)
                    cache[name] = no
                    return no
                except Exception:
                    pass
            return None

    def _safe_level_no(self, name: Any) -> int:
        """安全获取日志级别编号，失败返回 0（最低，等于不过滤）"""
        resolved = self._lookup_level_no(name)
        return 0 if resolved is None else resolved

    def _level_no(self, name: Any) -> int:
        """带缓存的级别号查询，避免每条日志都走 loguru 的级别表查找（热路径优化）。"""
        return self._safe_level_no(name)

    @staticmethod
    def _is_console_disabled(level_value: Any) -> bool:
        return level_value is False or (
            isinstance(level_value, str) and level_value.strip().upper() == "OFF"
        )

    def _should_mount_console(self) -> bool:
        return not self._is_console_disabled(self.console_level) and sys.stdout is not None

    def _refresh_sink_level_nos(self) -> None:
        """Refresh derived level thresholds for every active sink."""
        if not self._should_mount_console():
            self._console_level_no = float("inf")
        elif self.console_level is None:
            self._console_level_no = 0
        else:
            self._console_level_no = self._safe_level_no(self.console_level)
        self._file_level_no = (
            0 if self.file_level is None else self._safe_level_no(self.file_level)
        )
        core = getattr(getattr(self, "logger", None), "_core", None)
        if core is not None and core.handlers:
            self._min_level_no = min(
                self._console_level_no,
                self._file_level_no,
                core.min_level,
            )
        else:
            self._min_level_no = min(
                self._console_level_no,
                self._file_level_no,
            )

    def _effective_min_level_no(self) -> float:
        return self.logger._core.min_level

    def _emits(self, level_upper: str) -> bool:
        """Return whether any active sink emits the given level."""
        no = self._lookup_level_no(level_upper)
        if no is None:
            return False
        return no >= self._effective_min_level_no()

    def is_level_enabled(self, level: str) -> bool:
        """判断指定级别是否会被任一已启用 sink 输出。"""
        if getattr(self, "_cleanup_state", "open") != "open":
            return False
        return self._emits(level)

    def _msg(self, key: str, **kwargs) -> str:
        """消息格式化处理，优化性能

        对无参消息缓存模板文本；对有参消息直接格式化（参数通常每次不同，
        缓存命中率极低，省去昂贵的 key 序列化开销）。
        """
        try:
            messages = LANG_MAP.get(self.language) or LANG_MAP["zh"]
            if not kwargs:
                return messages.get(key, key)

            # 有参消息：直接格式化，不做缓存
            text = messages.get(key, key)
            str_kwargs = {}
            for k, v in kwargs.items():
                try:
                    str_kwargs[k] = str(v)
                except Exception:
                    str_kwargs[k] = f"<{type(v).__name__}>"
            return text.format(**str_kwargs)

        except KeyError as e:
            messages = LANG_MAP.get(self.language) or LANG_MAP["zh"]
            text = messages.get(key, key)
            err_tpl = messages.get('FORMAT_ERR_MISSING_PARAM', " (格式化错误: 缺少参数 {error})")
            return f"{text}{err_tpl.format(error=str(e))}"
        except Exception as e:
            messages = LANG_MAP.get(self.language) or LANG_MAP["zh"]
            text = messages.get(key, key)
            err_tpl = messages.get('FORMAT_ERR_GENERIC', " (格式化错误: {error})")
            return f"{text}{err_tpl.format(error=str(e))}"

    @staticmethod
    def _remaining_timeout(deadline: Optional[float]) -> Optional[float]:
        if deadline is None:
            return None
        return max(0.0, deadline - monotonic())

    def _shutdown_deadline(self) -> Optional[float]:
        if self.shutdown_timeout is None:
            return None
        return monotonic() + float(self.shutdown_timeout)

    def _remove_handlers(
        self,
        wait: bool = False,
        strict: bool = False,
        deadline: Optional[float] = None,
    ) -> None:
        if deadline is None:
            deadline = self._active_shutdown_deadline
        handler_ids = list(self._handler_ids)
        active_handlers = {
            getattr(handler, "_id", None): handler
            for handler in getattr(self.logger._core, "handlers", {}).values()
            if getattr(handler, "_id", None) in handler_ids
        }

        # 仅当本实例存在 enqueue 文件 handler 时才需要排空与 gc：
        # 控制台始终非 enqueue；enqueue=False 时没有 multiprocessing 队列/信号灯，
        # 无需 complete()/gc，也避免无意义地等待全局所有 handler。
        # Derive this from the handlers being retired, not the newly edited
        # ``self.enqueue`` value during reconfiguration.
        alive_enqueued = [
            handler
            for handler in active_handlers.values()
            if getattr(handler, "_enqueue", False) and getattr(handler, "writer_alive", False)
        ]
        all_enqueued = [
            handler
            for handler in getattr(self.logger._core, "handlers", {}).values()
            if getattr(handler, "_enqueue", False)
        ]
        need_drain = bool(wait and alive_enqueued)
        need_mp_gc = bool(
            wait
            and any(
                getattr(handler, "_enqueue", False)
                and getattr(handler, "_queue_backend", None) == "multiprocessing"
                for handler in active_handlers.values()
            )
        )

        if need_drain:
            # 在 remove 之前排空活跃的 enqueue 队列；若存在已死亡 writer 则跳过死队列
            # 避免阻塞或阻碍文件句柄关闭。
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                if all(getattr(h, "writer_alive", False) for h in all_enqueued):
                    self._run_complete(deadline=deadline)
                else:
                    for handler in alive_enqueued:
                        remaining = self._remaining_timeout(deadline)
                        if remaining is None:
                            handler.complete_queue()
                        else:
                            handler.complete_queue(timeout=remaining)
            else:
                # ``remove()`` below still drains via its FIFO stop marker.  A
                # synchronous close inside an event loop can therefore proceed
                # without the former unconditional ``time.sleep(0.1)`` delay.
                pass

        # Keep managed IDs and counters unchanged if draining fails so a later
        # cleanup can retry this phase without taking a fallback path or
        # counting the same dropped records twice.
        self._handler_ids.clear()

        first_error = None
        for handler_id, handler in active_handlers.items():
            try:
                remaining = self._remaining_timeout(deadline)
                if deadline is None:
                    self.logger.remove(handler_id)
                else:
                    self.logger.remove(handler_id, timeout=remaining)
            except Exception as exc:
                if handler not in self._failed_handler_stops:
                    self._failed_handler_stops.append(handler)
                if first_error is None:
                    first_error = exc
            finally:
                # Collect metrics AFTER stop() so errors raised while draining
                # the queue or background compression are never lost.
                self._collect_handler_metrics(handler)

        if need_mp_gc:
            # 强制垃圾回收，确保 multiprocessing.SimpleQueue 及其底层信号灯被释放
            gc.collect()
        if strict and first_error is not None:
            raise RuntimeError("Failed to remove one or more logger handlers") from first_error

    def _remove_remaining_handlers(
        self,
        strict: bool = False,
        deadline: Optional[float] = None,
    ) -> None:
        if deadline is None:
            deadline = self._active_shutdown_deadline
        """Remove sinks added through the exposed embedded logger as well."""
        remaining = {
            getattr(handler, "_id", None): handler
            for handler in getattr(self.logger._core, "handlers", {}).values()
        }
        first_error = None
        for handler_id, handler in remaining.items():
            try:
                remaining_timeout = self._remaining_timeout(deadline)
                if deadline is None:
                    self.logger.remove(handler_id)
                else:
                    self.logger.remove(handler_id, timeout=remaining_timeout)
            except Exception as exc:
                if handler not in self._failed_handler_stops:
                    self._failed_handler_stops.append(handler)
                if first_error is None:
                    first_error = exc
            finally:
                self._collect_handler_metrics(handler)
        if strict and first_error is not None:
            raise RuntimeError("Failed to remove one or more unmanaged logger handlers") from first_error

    def _collect_handler_metrics(self, handler) -> None:
        dropped = int(getattr(handler, "dropped_messages", 0))
        ser_err = int(getattr(handler, "serialization_errors", 0))
        sink_err = int(getattr(handler, "sink_errors", 0))
        drop_reasons = dict(getattr(handler, "drop_reasons", {}))

        prev_dropped = int(getattr(handler, "_collected_dropped", 0))
        prev_ser = int(getattr(handler, "_collected_serialization", 0))
        prev_sink = int(getattr(handler, "_collected_sink_errors", 0))
        prev_reasons = getattr(handler, "_collected_drop_reasons", None)
        if prev_reasons is None:
            prev_reasons = {}

        if dropped > prev_dropped:
            self._dropped_messages_total += dropped - prev_dropped
            handler._collected_dropped = dropped
        if ser_err > prev_ser:
            self._serialization_errors_total += ser_err - prev_ser
            handler._collected_serialization = ser_err
        if sink_err > prev_sink:
            self._sink_errors_total += sink_err - prev_sink
            handler._collected_sink_errors = sink_err
        for reason, count in drop_reasons.items():
            c = int(count)
            prev_c = int(prev_reasons.get(reason, 0))
            if c > prev_c:
                self._drop_reasons_total[reason] = self._drop_reasons_total.get(reason, 0) + (
                    c - prev_c
                )
                prev_reasons[reason] = c
        handler._collected_drop_reasons = prev_reasons

    def _retry_failed_handler_stops(
        self,
        strict: bool = False,
        deadline: Optional[float] = None,
    ) -> None:
        if deadline is None:
            deadline = self._active_shutdown_deadline
        pending = list(self._failed_handler_stops)
        self._failed_handler_stops.clear()
        first_error = None
        for handler in pending:
            try:
                remaining = self._remaining_timeout(deadline)
                if deadline is None:
                    handler.stop()
                else:
                    handler.stop(timeout=remaining)
            except Exception as exc:
                self._failed_handler_stops.append(handler)
                if first_error is None:
                    first_error = exc
            finally:
                self._collect_handler_metrics(handler)
        if strict and first_error is not None:
            raise RuntimeError("Failed to finish stopping logger handlers") from first_error

    def _run_complete(self, deadline: Optional[float] = None) -> None:
        """在同步上下文中正确驱动 Loguru 的 awaitable complete。"""
        if deadline is None:
            deadline = self._active_shutdown_deadline
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            remaining = self._remaining_timeout(deadline)
            completer = self.logger.complete(timeout=remaining)
            if not getattr(completer, "_tasks", True):
                return

            async def wait_complete():
                if remaining is None:
                    await completer
                else:
                    try:
                        await asyncio.wait_for(
                            completer,
                            timeout=self._remaining_timeout(deadline),
                        )
                    except asyncio.TimeoutError as exc:
                        raise TimeoutError(self._msg("ERR_SHUTDOWN_TIMEOUT_REACHED")) from exc

            asyncio.run(wait_complete())
            return
        raise RuntimeError(self._msg("ERR_RUNNING_LOOP"))

    def configure_logger(self) -> None:
        """配置日志记录器，添加错误处理和安全性检查"""
        with self._config_lock:
            self._ensure_open()
            self._configure_logger()

    def _configure_logger(self, *, _install_fallback: bool = False) -> None:
        old_handler_ids = list(self._handler_ids)
        old_config = getattr(self, "_last_good_config", None)
        has_previous_config = old_config is not None
        staged_logger = None
        staged_handlers = {}
        committed = False
        try:
            # 所有校验必须在修改 handler 之前完成。
            self._validate_config()
            self._ensure_log_directory()

            # Detect whether the new file sink targets the exact same file path
            # currently owned by an active managed file handler.  If so, defer
            # opening the new file descriptor until the old FileSink is drained
            # and closed to avoid dual-fd rotation loss and scrambled lines.
            new_file_path = os.path.abspath(
                os.path.join(self.log_dir, f"{self._process_file_name}.log")
            )
            escaped_new_file_path = os.path.abspath(self._escape_loguru_path(new_file_path))
            current_handlers = getattr(self.logger._core, "handlers", {})
            same_file_path = False
            if has_previous_config:
                for old_id in old_handler_ids:
                    old_handler = current_handlers.get(old_id)
                    sink = getattr(old_handler, "_sink", None)
                    sink_path = getattr(sink, "_path", None)
                    if sink_path is not None and os.path.abspath(sink_path) in {
                        new_file_path,
                        escaped_new_file_path,
                    }:
                        same_file_path = True
                        break
            if same_file_path:
                # Probe writability atomically via O_WRONLY|O_APPEND (no O_CREAT) so
                # a concurrent rotation renaming ``new_file_path`` between exists()
                # and access() cannot trigger a spurious PermissionError (TOCTOU).
                try:
                    probe_fd = os.open(new_file_path, os.O_WRONLY | os.O_APPEND)
                except FileNotFoundError:
                    pass
                except PermissionError as exc:
                    raise PermissionError(
                        self._msg("ERR_DIR_NOT_WRITABLE", dir=new_file_path)
                    ) from exc
                else:
                    os.close(probe_fd)

            # Recompute effective levels before building the isolated handler
            # set.  The current core remains untouched while files are opened
            # and formats are compiled.
            self._refresh_sink_level_nos()
            log_format = self._get_log_format()

            staged_logger, new_handler_ids, staged_handlers = self._build_staged_handlers(
                log_format,
                file_delay=same_file_path,
            )
            file_handler = staged_handlers[new_handler_ids[-1]]
            cutover_gate: Optional[threading.Event] = None
            if same_file_path:
                # Gate the new FileSink's first open/write until old handlers
                # finish draining and closing the file, without acquiring any
                # handler lock before ``core.lock`` (avoiding AB-BA deadlock
                # with ``os.fork()`` / ``remove()``).
                cutover_gate = threading.Event()
                file_handler._cutover_gate = cutover_gate

            old_handlers = {}
            try:
                old_handlers = self._swap_managed_handlers(
                    old_handler_ids, new_handler_ids, staged_handlers
                )
                committed = True
                self._handler_ids = list(new_handler_ids)

                # 重新缓存 opt(depth=1/2)，确保使用最新的 logger 配置
                self._logger_d1 = self.logger.opt(depth=1)
                self._logger_d2 = self.logger.opt(depth=2)
                self._refresh_sink_level_nos()
                self._last_good_config = self._config_snapshot()
                if old_handlers:
                    self._retire_detached_handlers(
                        old_handlers,
                        wait=True,
                        strict=False,
                        deadline=self._shutdown_deadline(),
                    )
            finally:
                if cutover_gate is not None:
                    file_handler._cutover_gate = None
                    cutover_gate.set()
            if self.process_isolation:
                try:
                    self._archive_retention(new_file_path)([])
                except Exception:
                    pass
            return
        except Exception as e:
            if committed:
                # The active core has already been atomically switched.  Do
                # not roll it back after a bookkeeping/retirement failure;
                # keep the new configuration and leave detached handlers in
                # the retry list instead.
                raise
            if staged_handlers:
                self._retire_detached_handlers(staged_handlers, wait=False, strict=False)
            if has_previous_config:
                assert old_config is not None
                self._restore_config(old_config)
                self._handler_ids = old_handler_ids
                self._logger_d1 = self.logger.opt(depth=1)
                self._logger_d2 = self.logger.opt(depth=2)
                raise
            if isinstance(e, (ValueError, TypeError)):
                raise
            self._handler_ids = []
            if _install_fallback:
                self._fallback_configuration()
            raise RuntimeError(self._msg('ERR_CONFIG_FAILED', error=str(e))) from e

    def _build_staged_handlers(self, log_format: str, *, file_delay: bool = False):
        """Build managed handlers on an isolated core and reserve unique IDs."""
        staged_logger = create_logger(stderr=False, register_atexit=False)
        current_core = self.logger._core
        staged_core = staged_logger._core
        mount_console = self._should_mount_console()
        reserved_count = 2 if mount_console else 1
        with current_core.lock:
            start_id = current_core.handlers_count
            current_core.handlers_count += reserved_count
            # Preserve custom levels registered through the exposed embedded
            # logger.  Handler construction only needs these immutable lookup
            # tables; the staged core never receives user records.
            staged_core.levels = current_core.levels.copy()
            staged_core.levels_lookup = current_core.levels_lookup.copy()
            staged_core.levels_ansi_codes = current_core.levels_ansi_codes
        staged_core.handlers_count = start_id

        handler_ids = []
        try:
            if mount_console:
                handler_ids.append(
                    self._add_console_handler(log_format, target_logger=staged_logger)
                )
            handler_ids.append(
                self._add_file_handler(log_format, target_logger=staged_logger, delay=file_delay)
            )
        except Exception:
            for handler_id in list(handler_ids):
                try:
                    staged_logger.remove(handler_id)
                except Exception:
                    pass
            raise
        handlers = {
            handler_id: staged_core.handlers[handler_id]
            for handler_id in handler_ids
        }
        return staged_logger, handler_ids, handlers

    def _swap_managed_handlers(self, old_handler_ids, new_handler_ids, new_handlers):
        """Atomically replace only this instance's managed handlers."""
        core = self.logger._core
        with core.lock:
            old_handlers = {
                handler_id: core.handlers[handler_id]
                for handler_id in old_handler_ids
                if handler_id in core.handlers
            }
            handlers = {
                handler_id: handler
                for handler_id, handler in core.handlers.items()
                if handler_id not in old_handler_ids
            }
            handlers.update(new_handlers)
            for new_handler in new_handlers.values():
                if getattr(new_handler, "_colorize", False) and not getattr(
                    new_handler, "_is_formatter_dynamic", False
                ):
                    precolorized = getattr(new_handler, "_precolorized_formats", None)
                    if isinstance(precolorized, dict):
                        for level_name in core.levels_ansi_codes:
                            if level_name not in precolorized:
                                new_handler.update_format(level_name)
            core.handlers = handlers
            core.min_level = min(
                (handler.levelno for handler in handlers.values()),
                default=float("inf"),
            )
        return old_handlers

    def _retire_detached_handlers(
        self,
        handlers,
        wait: bool = False,
        strict: bool = False,
        deadline: Optional[float] = None,
    ) -> None:
        """Drain and stop handlers which are no longer in the active core."""
        first_error = None
        if wait:
            for handler in handlers.values():
                try:
                    timeout = self._remaining_timeout(deadline)
                    if timeout is None:
                        handler.complete_queue()
                    else:
                        handler.complete_queue(timeout=timeout)
                except Exception as exc:
                    if handler not in self._failed_handler_stops:
                        self._failed_handler_stops.append(handler)
                    if first_error is None:
                        first_error = exc
        for handler in handlers.values():
            stop_succeeded = False
            try:
                timeout = self._remaining_timeout(deadline)
                if timeout is None:
                    handler.stop()
                else:
                    handler.stop(timeout=timeout)
                stop_succeeded = True
            except Exception as exc:
                if handler not in self._failed_handler_stops:
                    self._failed_handler_stops.append(handler)
                if first_error is None:
                    first_error = exc
            self._collect_handler_metrics(handler)
            # A stop which succeeded after a failed drain no longer needs a
            # retry; only genuinely unfinished handlers remain pending.
            if stop_succeeded and handler in self._failed_handler_stops:
                self._failed_handler_stops.remove(handler)
        if strict and first_error is not None:
            raise RuntimeError("Failed to retire one or more logger handlers") from first_error
    
    def _validate_config(self) -> None:
        """验证配置参数"""
        self._validate_config_values(self._config_snapshot())

    def _validate_config_values(self, values: Dict[str, Any]) -> None:
        """Validate a candidate configuration mapping without mutating ``self``."""
        lang = str(values.get("language", self.language)).strip().lower()
        max_size = values["max_size"]
        retention = values["retention"]
        compression = values["compression"]
        queue_backend = values["queue_backend"]
        queue_size = values["queue_size"]
        overflow_policy = values["overflow_policy"]
        queue_timeout = values["queue_timeout"]
        shutdown_timeout = values["shutdown_timeout"]
        defer_format = values["defer_format"]
        enqueue = values["enqueue"]

        if isinstance(max_size, bool) or not isinstance(max_size, int) or max_size <= 0:
            raise ValueError(get_message(lang, 'ERR_MAX_SIZE'))

        rotation = values.get("rotation")
        if rotation is not None:
            if isinstance(rotation, bool):
                raise ValueError("Invalid rotation: boolean values are not supported")
            if isinstance(rotation, (int, float)) and (
                not math.isfinite(rotation) or rotation <= 0
            ):
                raise ValueError("Invalid rotation size: must be a positive finite number")
            if isinstance(rotation, timedelta) and rotation.total_seconds() <= 0:
                raise ValueError("Invalid rotation interval: must be positive")
            from .yyds_loguru._file_sink import FileSink

            FileSink._make_rotation_function(rotation)

        if not isinstance(retention, str) or not retention.strip():
            raise ValueError(get_message(lang, 'ERR_RETENTION'))
        from .yyds_loguru._string_parsers import parse_duration
        duration = parse_duration(retention)
        if duration is None or duration.total_seconds() <= 0:
            raise ValueError("Cannot parse retention from: '%s'" % retention)

        custom_format = values.get("custom_format")
        if custom_format is not None:
            if not isinstance(custom_format, str):
                raise TypeError(
                    "Invalid format, it should be a string, not: '%s'" % type(custom_format).__name__
                )
            if custom_format:
                from .yyds_loguru._colorizer import Colorizer
                try:
                    Colorizer.prepare_format(custom_format + "\n{exception}")
                except ValueError as exc:
                    raise ValueError(
                        "Invalid format, color markups could not be parsed correctly"
                    ) from exc

        if lang not in ('zh', 'en'):
            raise ValueError(get_message(lang, 'ERR_LANGUAGE'))

        if compression is not None and compression not in ('zip', 'gz', 'tar'):
            raise ValueError(get_message(lang, 'ERR_COMPRESSION'))

        if queue_backend not in {"multiprocessing", "thread"}:
            raise ValueError(get_message(lang, "ERR_QUEUE_BACKEND"))

        if queue_size is not None and (
            isinstance(queue_size, bool)
            or not isinstance(queue_size, int)
            or queue_size <= 0
        ):
            raise TypeError(get_message(lang, "ERR_QUEUE_SIZE"))
        if overflow_policy not in {"block", "drop"}:
            raise ValueError(get_message(lang, "ERR_OVERFLOW_POLICY"))
        if queue_timeout is not None and (
            isinstance(queue_timeout, bool)
            or not isinstance(queue_timeout, (int, float))
            or queue_timeout < 0
            or not math.isfinite(queue_timeout)
        ):
            raise ValueError(get_message(lang, "ERR_QUEUE_TIMEOUT"))
        if shutdown_timeout is not None and (
            isinstance(shutdown_timeout, bool)
            or not isinstance(shutdown_timeout, (int, float))
            or shutdown_timeout <= 0
            or not math.isfinite(shutdown_timeout)
        ):
            raise ValueError(get_message(lang, "ERR_SHUTDOWN_TIMEOUT"))

        if defer_format and (not enqueue or queue_backend != "thread"):
            raise ValueError(
                "defer_format requires enqueue=True and queue_backend='thread'"
            )

        # 校验级别名是否被 loguru 识别（支持大小写无关标准级别、自定义级别与非负整数级别）
        for lvl_name, lvl_value in (
            ("console_level", values["console_level"]),
            ("file_level", values["file_level"]),
        ):
            if lvl_value is None:
                continue
            self._resolve_sink_level(lvl_name, lvl_value, lang)

    def _resolve_sink_level(self, lvl_name: str, lvl_value: Any, lang: Optional[str] = None) -> Any:
        effective_lang = lang or self.language
        if lvl_name == "console_level" and self._is_console_disabled(lvl_value):
            return False if lvl_value is False else "OFF"
        if isinstance(lvl_value, bool):
            raise ValueError(
                get_message(effective_lang, "ERR_INVALID_LEVEL", name=lvl_name, value=repr(lvl_value))
            )
        if isinstance(lvl_value, int):
            if lvl_value < 0:
                raise ValueError(
                    get_message(effective_lang, "ERR_INVALID_LEVEL", name=lvl_name, value=repr(lvl_value))
                )
            return lvl_value
        if isinstance(lvl_value, str):
            try:
                self.logger.level(lvl_value)
                return lvl_value
            except Exception:
                upper = lvl_value.strip().upper()
                try:
                    self.logger.level(upper)
                    return upper
                except Exception:
                    raise ValueError(
                        get_message(
                            effective_lang, "ERR_INVALID_LEVEL", name=lvl_name, value=repr(lvl_value)
                        )
                    ) from None
        raise ValueError(
            get_message(effective_lang, "ERR_INVALID_LEVEL", name=lvl_name, value=repr(lvl_value))
        )

    
    def _ensure_log_directory(self) -> None:
        """确保日志目录存在且可写"""
        try:
            os.makedirs(self.log_dir, exist_ok=True)
            if not os.access(self.log_dir, os.W_OK):
                raise RuntimeError(self._msg('ERR_DIR_NOT_WRITABLE', dir=self.log_dir))
        except OSError as e:
            raise RuntimeError(self._msg('ERR_CANNOT_CREATE_DIR', error=str(e)))
    
    def _get_log_format(self) -> str:
        """获取日志格式"""
        if self.custom_format:
            return self.custom_format
        
        return (
            "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | "
            "<level>{level: <8}</level> | "
            "ReqID:{extra[request_id]} | "
            "<cyan>{file}</cyan>:<cyan>{line}</cyan> | "
            "<magenta>{process}</magenta> | "
            "<level>{message}</level>"
        )
    
    def _dynamic_level_kwargs(self, static_level: Optional[Any]) -> Dict[str, Any]:
        """Return a sink level, using 0 when no filtering is requested."""
        if static_level is None:
            return {"level": 0}
        return {"level": self._resolve_sink_level("level", static_level)}

    def _archive_retention(self, active_path: str):
        """Build retention for this sink's rotated archives only.

        With compression enabled, only archives ending in ``.log.<format>``
        are eligible. Without compression, only rotated ``.log`` files are
        eligible. The active file and files of another sink are never removed.
        When ``process_isolation=True``, expired rotated archives and expired
        orphaned ``.pid<old_pid>.log`` files left behind by exited workers of
        the same ``file_name`` are also cleaned up.
        """
        from .yyds_loguru._string_parsers import parse_duration

        duration = parse_duration(self.retention)
        if duration is None or duration.total_seconds() <= 0:
            raise ValueError("Cannot parse retention from: '%s'" % self.retention)

        active_path = os.path.abspath(active_path)
        root, extension = os.path.splitext(active_path)
        archive_suffix = extension
        if self.compression:
            archive_suffix += "." + self.compression.lstrip(".")
        ts_pattern = (
            r"\.\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}(?:_\d+)?"
            r"(?:\.\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}(?:_\d+)?|\.\d+)*"
        )
        archive_pattern = re.compile(
            r"^"
            + re.escape(root)
            + ts_pattern
            + re.escape(archive_suffix)
            + r"$"
        )
        process_isolated = bool(self.process_isolation)
        log_dir_abs = os.path.dirname(active_path)
        pid_prefix = f"{self.file_name}.pid"
        base_root = os.path.abspath(os.path.join(log_dir_abs, self.file_name))
        pid_archive_pattern = (
            re.compile(
                r"^"
                + re.escape(base_root)
                + r"\.pid(?P<pid>\d+)"
                + ts_pattern
                + re.escape(archive_suffix)
                + r"$"
            )
            if process_isolated
            else None
        )
        pid_orphan_pattern = (
            re.compile(
                r"^"
                + re.escape(base_root)
                + r"\.pid(?P<pid>\d+)"
                + re.escape(extension)
                + r"$"
            )
            if process_isolated
            else None
        )
        archive_tmp_pattern = (
            re.compile(
                r"^"
                + re.escape(base_root if process_isolated else root)
                + (r"\.pid\d+" if process_isolated else r"")
                + ts_pattern
                + re.escape(archive_suffix)
                + r"\.tmp\.(?P<tmp_pid>\d+)\.\d+(?:\.\d+)?$"
            )
            if self.compression
            else None
        )
        expiry_seconds = duration.total_seconds()

        file_prefix = f"{self.file_name}."

        def retain_archives(logs) -> None:
            deadline = time.time() - expiry_seconds
            candidates = {os.path.abspath(p) for p in logs}
            if process_isolated or archive_tmp_pattern is not None:
                try:
                    with os.scandir(log_dir_abs) as entries:
                        for entry in entries:
                            name = entry.name
                            if process_isolated and name.startswith(pid_prefix):
                                try:
                                    if entry.is_file(follow_symlinks=False):
                                        candidates.add(os.path.abspath(entry.path))
                                except OSError:
                                    continue
                            elif (
                                archive_tmp_pattern is not None
                                and name.startswith(file_prefix)
                                and ".tmp." in name
                            ):
                                try:
                                    if entry.is_file(follow_symlinks=False):
                                        candidates.add(os.path.abspath(entry.path))
                                except OSError:
                                    continue
                except OSError:
                    pass
            current_pid = os.getpid()
            for absolute_path in candidates:
                if absolute_path == active_path or os.path.islink(absolute_path):
                    continue
                eligible = bool(archive_pattern.match(absolute_path))
                if not eligible and pid_archive_pattern is not None:
                    if pid_archive_pattern.match(absolute_path):
                        eligible = True
                    elif pid_orphan_pattern is not None:
                        match = pid_orphan_pattern.match(absolute_path)
                        if match is not None:
                            owner_pid = int(match.group("pid"))
                            if owner_pid != current_pid and not _is_pid_alive(owner_pid):
                                eligible = True
                if not eligible and archive_tmp_pattern is not None:
                    tmp_match = archive_tmp_pattern.match(absolute_path)
                    if tmp_match is not None:
                        tmp_pid = int(tmp_match.group("tmp_pid"))
                        if tmp_pid != current_pid and not _is_pid_alive(tmp_pid):
                            eligible = True
                if not eligible:
                    continue
                try:
                    if os.path.getmtime(absolute_path) <= deadline:
                        os.remove(absolute_path)
                except OSError:
                    continue

        return retain_archives

    def _add_console_handler(self, log_format: str, target_logger=None) -> int:
        """添加控制台处理器。

        默认不使用 enqueue（直接写 stdout）；当设置 ``console_enqueue=True`` 时，
        控制台输出走本地线程队列，避免容器 stdout 管道反压阻塞调用线程。
        """
        kwargs = self._dynamic_level_kwargs(self.console_level)
        target = self.logger if target_logger is None else target_logger
        handler_id = target.add(
            sys.stdout,
            format=log_format,
            enqueue=self.console_enqueue,
            defer_format=self.defer_format if self.console_enqueue else False,
            diagnose=self.diagnose,
            backtrace=self.backtrace,
            serialize=self.console_serialize,
            **kwargs,
            queue_size=self.queue_size,
            overflow_policy=self.overflow_policy,
            queue_timeout=self.queue_timeout,
            queue_backend="thread" if self.console_enqueue else self.queue_backend,
            shutdown_timeout=self.shutdown_timeout,
        )
        return handler_id
    
    @staticmethod
    def _escape_loguru_path(path: str) -> str:
        """Escape literal braces so FileSink does not parse dir/file names as templates."""
        return path.replace("{", "{{").replace("}", "}}")

    def _add_file_handler(
        self,
        log_format: str,
        target_logger=None,
        *,
        delay: bool = False,
    ) -> int:
        """添加主日志文件处理器。"""
        kwargs = self._dynamic_level_kwargs(self.file_level)
        main_log_path = os.path.join(self.log_dir, f"{self._process_file_name}.log")
        sink_path = self._escape_loguru_path(main_log_path)
        target = self.logger if target_logger is None else target_logger
        effective_rotation = (
            f"{self.max_size} MB" if self.rotation is None else self.rotation
        )
        effective_async_compression = (
            bool(self.enqueue)
            if self.async_compression is None
            else bool(self.async_compression)
        )
        handler_id = target.add(
            sink_path,
            format=log_format,
            rotation=effective_rotation,
            retention=self._archive_retention(main_log_path),
            compression=self.compression,
            async_compression=effective_async_compression,
            watch=self.watch,
            encoding='utf-8',
            delay=delay,
            enqueue=self.enqueue,
            diagnose=self.diagnose,
            backtrace=self.backtrace,
            serialize=self.serialize,
            defer_format=self.defer_format,
            **kwargs,
            queue_size=self.queue_size,
            overflow_policy=self.overflow_policy,
            queue_timeout=self.queue_timeout,
            queue_backend=self.queue_backend,
            shutdown_timeout=self.shutdown_timeout,
        )
        return handler_id
    
    def _fallback_configuration(self) -> None:
        """配置失败时的后备方案"""
        self._remove_handlers()
        if sys.stderr is None:
            return
        handler_id = self.logger.add(
            sys.stderr,
            format="<red>{time:YYYY-MM-DD HH:mm:ss}</red> | <level>{level: <8}</level> | <level>{message}</level>",
            level="ERROR"
        )
        self._handler_ids.append(handler_id)

    def setup_exception_handler(self) -> None:
        """
        设置统一的异常处理函数，将未处理的异常记录到日志。
        """
        self._ensure_open()
        from .lifecycle import (
            restore_exception_handler,
            restore_exception_hook_state,
            setup_exception_handler,
        )
        self._restore_exception_fn = restore_exception_handler
        self._finalizer_state["restore_exception_state_fn"] = restore_exception_hook_state
        return setup_exception_handler(self)

    def _restore_exception_handler(self) -> None:
        if self._exception_hook is None and self._threading_exception_hook is None:
            return
        restore_fn: Any = self._restore_exception_fn
        if restore_fn is None:
            from .lifecycle import restore_exception_handler

            restore_fn = restore_exception_handler
        return restore_fn(self)

    def _active_handlers_snapshot(self):
        return list(getattr(self.logger._core, "handlers", {}).values())

    def get_queue_dropped(self) -> int:
        """Return records dropped by queue overflow or serialization failure."""
        current = sum(
            max(
                0,
                int(getattr(handler, "dropped_messages", 0))
                - int(getattr(handler, "_collected_dropped", 0)),
            )
            for handler in self._active_handlers_snapshot()
        )
        return self._dropped_messages_total + current

    def get_queue_serialization_errors(self) -> int:
        """Return records rejected by formatting or serialization failure."""
        current = sum(
            max(
                0,
                int(getattr(handler, "serialization_errors", 0))
                - int(getattr(handler, "_collected_serialization", 0)),
            )
            for handler in self._active_handlers_snapshot()
        )
        return self._serialization_errors_total + current

    def get_sink_errors(self) -> int:
        """Return cumulative sink write or rotation errors across active and retired handlers."""
        current = sum(
            max(
                0,
                int(getattr(handler, "sink_errors", 0))
                - int(getattr(handler, "_collected_sink_errors", 0)),
            )
            for handler in self._active_handlers_snapshot()
        )
        return self._sink_errors_total + current

    def _queue_handlers(self):
        return [
            handler
            for handler in getattr(self.logger._core, "handlers", {}).values()
            if getattr(handler, "_enqueue", False)
        ]

    def _queue_drop_reasons(self) -> Dict[str, int]:
        reasons = dict(self._drop_reasons_total)
        for handler in self._active_handlers_snapshot():
            prev_reasons = getattr(handler, "_collected_drop_reasons", None) or {}
            for reason, count in getattr(handler, "drop_reasons", {}).items():
                delta = max(0, int(count) - int(prev_reasons.get(reason, 0)))
                reasons[reason] = reasons.get(reason, 0) + delta
        return reasons

    def get_queue_status(self) -> Dict[str, Any]:
        """Return the configured queue policy and the cumulative drop count."""
        with self._config_lock:
            handlers = self._queue_handlers()
            depths = [getattr(handler, "queue_depth", None) for handler in handlers]
            capacities = [getattr(handler, "queue_capacity", None) for handler in handlers]
            known_depths = [depth for depth in depths if depth is not None]
            total_depth = None if len(known_depths) != len(depths) else sum(known_depths)
            finite_capacities = [capacity for capacity in capacities if capacity is not None]
            total_capacity = None if len(finite_capacities) != len(capacities) else sum(finite_capacities)
            utilization = (
                (total_depth / total_capacity)
                if total_depth is not None and total_capacity
                else None
            )
            backends = sorted({str(getattr(handler, "_queue_backend", self.queue_backend)) for handler in handlers})
            return {
                "enabled": bool(handlers),
                "size": self.queue_size,
                "capacity": total_capacity,
                "depth": total_depth,
                "utilization": utilization,
                "overflow_policy": self.overflow_policy,
                "timeout": self.queue_timeout,
                "backend": backends[0] if len(backends) == 1 else ("mixed" if backends else self.queue_backend),
                "defer_format": bool(self.defer_format),
                "shutdown_timeout": self.shutdown_timeout,
                "dropped_messages": self.get_queue_dropped(),
                "serialization_errors": self.get_queue_serialization_errors(),
                "drop_reasons": self._queue_drop_reasons(),
                "writer_alive": bool(handlers) and all(
                    bool(getattr(handler, "writer_alive", False)) for handler in handlers
                ),
                "sink_errors": self.get_sink_errors(),
                "handlers": [
                    {
                        "id": getattr(handler, "_id", None),
                        "backend": getattr(handler, "_queue_backend", self.queue_backend),
                        "defer_format": bool(getattr(handler, "_defer_format", False)),
                        "depth": getattr(handler, "queue_depth", None),
                        "capacity": getattr(handler, "queue_capacity", None),
                        "writer_alive": bool(getattr(handler, "writer_alive", False)),
                        "dropped_messages": int(getattr(handler, "dropped_messages", 0)),
                        "serialization_errors": int(getattr(handler, "serialization_errors", 0)),
                        "sink_errors": int(getattr(handler, "sink_errors", 0)),
                        "pending_compressions": int(
                            getattr(getattr(handler, "_sink", None), "pending_compressions", 0)
                        ),
                        "drop_reasons": getattr(handler, "drop_reasons", {}),
                        "last_error": (
                            repr(getattr(handler, "last_error", None))
                            if getattr(handler, "last_error", None) is not None
                            else None
                        ),
                    }
                    for handler in handlers
                ],
            }

    def get_health(self) -> Dict[str, Any]:
        """Return local log-storage health together with this logger's state."""
        from .health import LogHealthChecker

        with self._config_lock:
            if self._health_checker is None or self._health_checker_lang != self.language:
                self._health_checker = LogHealthChecker(language=self.language)
                self._health_checker_lang = self.language
            checker = self._health_checker
            log_dir = self.log_dir
            queue_status = self.get_queue_status()
            state_snapshot = {
                "state": self._cleanup_state,
                "enqueue": bool(self.enqueue),
                "queue_backend": self.queue_backend,
                "defer_format": bool(self.defer_format),
                "queue_dropped": queue_status["dropped_messages"],
                "queue_serialization_errors": queue_status["serialization_errors"],
                "handler_count": len(getattr(self.logger._core, "handlers", {})),
                "queue_depth": queue_status["depth"],
                "queue_capacity": queue_status["capacity"],
                "queue_utilization": queue_status["utilization"],
                "queue_writer_alive": queue_status["writer_alive"],
                "queue_drop_reasons": queue_status["drop_reasons"],
                "queue_sink_errors": queue_status["sink_errors"],
                "pending_handler_stops": len(self._failed_handler_stops),
            }
        result = checker.check_health(log_dir)
        result["logger"] = state_snapshot
        if state_snapshot["state"] == "failed":
            result["errors"].append(self._msg("HEALTH_LOGGER_FAILED"))
            if result["status"] != "error":
                result["status"] = "critical"
        elif (
            state_snapshot["state"] == "open"
            and queue_status["enabled"]
            and not state_snapshot["queue_writer_alive"]
        ):
            result["errors"].append(self._msg("HEALTH_WRITER_DEAD"))
            if result["status"] != "error":
                result["status"] = "critical"
        if state_snapshot["queue_sink_errors"] > 0:
            result["warnings"].append(
                self._msg("HEALTH_SINK_ERRORS", count=state_snapshot["queue_sink_errors"])
            )
            if result["status"] == "healthy":
                result["status"] = "warning"
        if state_snapshot["pending_handler_stops"] > 0:
            result["warnings"].append(
                self._msg(
                    "HEALTH_PENDING_HANDLER_STOPS",
                    count=state_snapshot["pending_handler_stops"],
                )
            )
            if result["status"] == "healthy":
                result["status"] = "warning"
        return result

    def capture_std_logging(self, level: Union[str, int] = "DEBUG",
                            names: Optional[List[str]] = None,
                            clear_existing: bool = False) -> None:
        """接管标准库 logging，把三方库（uvicorn/sqlalchemy/requests 等）日志统一汇入本管道。

        Args:
            level: 拦截的最低级别。
            names: 仅接管指定 logger 名称列表；None 表示接管 root（全局）。
            clear_existing: 是否清空目标 logger 既有的 handler。
        """
        self._ensure_open()
        from .stdlib_bridge import (
            capture_std_logging,
            restore_std_logging,
            restore_std_logging_state,
        )
        self._restore_std_logging_fn = restore_std_logging
        self._finalizer_state["restore_std_state_fn"] = restore_std_logging_state
        return capture_std_logging(self, level=level, names=names,
                                   clear_existing=clear_existing)

    def _restore_std_logging(self) -> None:
        """恢复被 capture_std_logging 修改的标准库 logging 状态"""
        if self._std_logging_state is None:
            return
        restore_fn: Any = self._restore_std_logging_fn
        if restore_fn is None:
            from .stdlib_bridge import restore_std_logging

            restore_fn = restore_std_logging
        return restore_fn(self)

    def setup_signal_handlers(self) -> None:
        """注册 SIGTERM/SIGINT，退出前调用 cleanup 排空 enqueue 队列，避免容器停服丢日志。"""
        self._ensure_open()
        from .lifecycle import (
            restore_signal_handler_state,
            restore_signal_handlers,
            setup_signal_handlers,
        )
        self._restore_signal_fn = restore_signal_handlers
        self._finalizer_state["restore_signal_state_fn"] = restore_signal_handler_state
        return setup_signal_handlers(self)

    def _restore_signal_handlers(self) -> None:
        """恢复被 setup_signal_handlers 替换的信号处理函数"""
        if (
            not self._signal_handlers
            and not self._prev_signal_handlers
            and self._signal_cleanup_thread is None
        ):
            return
        restore_fn: Any = self._restore_signal_fn
        if restore_fn is None:
            from .lifecycle import restore_signal_handlers

            restore_fn = restore_signal_handlers
        return restore_fn(self)

    def bind(self, **kwargs: Any) -> Any:
        """绑定结构化上下文字段（如 trace_id/span_id/user_id），返回带上下文的 logger。

        配合 serialize=True 时，这些字段会自动出现在 JSON 日志中。
        """
        self._ensure_open()
        return self.logger.bind(**kwargs)

    def contextualize(self, **kwargs: Any) -> Any:
        """在 with 作用域内临时注入结构化上下文字段（线程/协程安全）。

        示例：
            with logger.contextualize(trace_id="abc", span_id="01"):
                logger.info("处理中")
        """
        self._ensure_open()
        return self.logger.contextualize(**kwargs)

    def set_request_id(self, request_id: str) -> Any:
        """设置当前上下文的 request_id，返回 token（可用于 reset）"""
        return self.request_id_var.set(request_id or "-")

    def get_request_id(self) -> str:
        """获取当前上下文的 request_id"""
        return self.request_id_var.get()

    def __getattr__(self, name: str) -> Any:
        """
        使 YydsLogger 支持直接访问底层 Loguru Logger 的辅助方法（如 add/remove/catch/opt/patch）。

        Args:
            name (str): 属性名称。
        """
        # 防止初始化异常时 logger 尚未创建导致无限递归
        if name.startswith("_"):
            raise AttributeError(f"'{type(self).__name__}' object has no attribute '{name}'")
        raw_target = self.__dict__.get("logger")
        if raw_target is None:
            raise AttributeError(f"'{type(self).__name__}' object has no attribute '{name}'")
        try:
            attr = getattr(raw_target, name)
        except AttributeError:
            raise AttributeError(
                f"'{type(self).__name__}' object has no attribute '{name}'"
            ) from None
        if getattr(self, "_cleanup_state", "open") != "open":
            if callable(attr):
                def _closed_method(*args: Any, **kwargs: Any) -> Any:
                    self._ensure_open()

                return _closed_method
            self._ensure_open()
        return attr

    def level(self, name: str, no: Any = None, color: Any = None, icon: Any = None) -> Any:
        self._ensure_open()
        result = self._logger_d1.level(name, no=no, color=color, icon=icon)
        if no is not None:
            self._level_no_cache.clear()
        return result

    def _normalize_log_level_arg(self, level: Any) -> Any:
        if isinstance(level, bool):
            raise TypeError(
                "Invalid level, it should be an integer or a string, not: 'bool'"
            )
        if isinstance(level, str):
            raw_lookup = self.logger._core.levels_lookup
            if level in raw_lookup:
                return level
            stripped = level.strip()
            if stripped in raw_lookup:
                return stripped
            upper = stripped.upper()
            if upper in raw_lookup:
                return upper
        return level

    def log(self, level: Union[str, int], message: str, *args: Any, **kwargs: Any) -> None:
        if self._cleanup_state != "open":
            self._ensure_open()
        return self._logger_d1.log(self._normalize_log_level_arg(level), message, *args, **kwargs)

    def debug(self, message: str, *args: Any, **kwargs: Any) -> None:
        if self._cleanup_state != "open":
            self._ensure_open()
        return self._logger_d1.debug(message, *args, **kwargs)

    def info(self, message: str, *args: Any, **kwargs: Any) -> None:
        if self._cleanup_state != "open":
            self._ensure_open()
        return self._logger_d1.info(message, *args, **kwargs)

    def warning(self, message: str, *args: Any, **kwargs: Any) -> None:
        if self._cleanup_state != "open":
            self._ensure_open()
        return self._logger_d1.warning(message, *args, **kwargs)

    def error(self, message: str, *args: Any, **kwargs: Any) -> None:
        if self._cleanup_state != "open":
            self._ensure_open()
        return self._logger_d1.error(message, *args, **kwargs)

    def critical(self, message: str, *args: Any, **kwargs: Any) -> None:
        if self._cleanup_state != "open":
            self._ensure_open()
        return self._logger_d1.critical(message, *args, **kwargs)

    def exception(self, message: str, *args: Any, **kwargs: Any) -> None:
        if self._cleanup_state != "open":
            self._ensure_open()
        return self._logger_d1.exception(message, *args, **kwargs)

    def success(self, message: str, *args: Any, **kwargs: Any) -> None:
        if self._cleanup_state != "open":
            self._ensure_open()
        return self._logger_d1.success(message, *args, **kwargs)

    def trace(self, message: str, *args: Any, **kwargs: Any) -> None:
        if self._cleanup_state != "open":
            self._ensure_open()
        return self._logger_d1.trace(message, *args, **kwargs)

    def log_decorator(self, msg: Any = None, level: Union[str, int] = "ERROR", trace: bool = True,
                      reraise: bool = True) -> Any:
        from .decorators import log_decorator
        return log_decorator(self, msg=msg, level=level, trace=trace, reraise=reraise)

    def time_it(self, func: Any = None, *, line_by_line: bool = False) -> Any:
        from .decorators import time_it
        return time_it(self, func=func, line_by_line=line_by_line)


    def _run_sync_line_profiler(self, func, *args, **kwargs):
        from .profiling import run_sync
        return run_sync(self, func, *args, **kwargs)

    async def _run_async_line_profiler(self, func, *args, **kwargs):
        from .profiling import run_async
        return await run_async(self, func, *args, **kwargs)

    def _log_exception(self, func_name: str, error: Exception, msg_key: str,
                     level: Any, trace: bool, is_async: bool):
        """统一的异常记录处理，增强错误信息显示"""
        if getattr(self, "_cleanup_state", "open") != "open":
            return
        d2 = self._logger_d2
        try:
            level_no = self._lookup_level_no(level)
            # 获取调用栈信息
            tb = traceback.extract_tb(error.__traceback__)

            # 安全地获取消息
            messages = LANG_MAP.get(self.language) or LANG_MAP["zh"]
            error_msg = self._msg(msg_key) if msg_key in messages else self._msg('OCCURRENCE_EXCEPTION', error=msg_key)

            # 安全地格式化错误信息
            error_type = type(error).__name__
            if error is None:
                error_value = "None"
            else:
                try:
                    error_value = str(error)
                except Exception:
                    error_value = f"<unprintable {error_type} object>"

            # 获取错误发生的具体位置
            if tb:
                # 获取最后一个调用帧(通常是错误发生的地方)
                last_frame = tb[-1]
                error_location = f"{last_frame.filename}:{last_frame.lineno}:{last_frame.name}"
                line_content = last_frame.line.strip() if last_frame.line else self._msg('UNKNOWN_CODE_LINE')
            else:
                error_location = self._msg('UNKNOWN_LOCATION')
                line_content = self._msg('UNKNOWN_CODE_LINE')

            # 组合详细的错误消息
            full_error_msg = (
                f"{error_msg} [{error_type}]: {error_value} | "
                f"{self._msg('LABEL_LOCATION')}: {error_location} | "
                f"{self._msg('LABEL_CODE')}: {line_content}"
            )

            effective_level = (
                self._normalize_log_level_arg(level) if level_no is not None else "ERROR"
            )
            d2.log(effective_level, full_error_msg)

            if trace:
                # 记录完整的异常堆栈（遵循装饰器指定的 level 并直接传入 error）
                exc_opt: Any = error if isinstance(error, BaseException) else True
                self.logger.opt(depth=2, exception=exc_opt).log(
                    effective_level, self._msg('FULL_EXCEPTION_STACK')
                )

                # 记录调用链信息
                if len(tb) > 1:
                    call_chain = [
                        f"{frame.filename}:{frame.lineno}:{frame.name}"
                        for frame in tb[-3:]
                    ]
                    d2.log(effective_level, self._msg('CALL_CHAIN', chain=' -> '.join(call_chain)))

            # 记录函数调用结束（INFO 不输出时跳过）
            if self._info_level_no >= self._effective_min_level_no():
                end_msg = self._msg('END_ASYNC_FUNCTION_CALL' if is_async else 'END_FUNCTION_CALL')
                d2.info(end_msg)

        except Exception as e:
            # 如果格式化失败，使用最基本的错误记录
            try:
                d2.error(self._msg('ERROR_RECORDING_EXCEPTION', error=str(e)))
                if trace:
                    self.logger.opt(depth=2, exception=True).error(self._msg('ORIGINAL_EXCEPTION_STACK'))
            except Exception:
                pass

    @staticmethod
    def _format_value(val, max_len: int = 1024) -> str:
        """通用的参数/结果格式化"""
        try:
            if isinstance(val, (list, tuple)):
                return f"[{len(val)} items]"
            if isinstance(val, dict):
                return f"{{{len(val)} items}}"
            text = val if isinstance(val, str) else str(val)
            if len(text) > max_len:
                return text[: max_len - 3] + "..."
            return text
        except Exception:
            return f"<{type(val).__name__}>"

    def _log_start(self, func_name, args, kwargs, is_async=False):
        """
        记录函数调用开始的公共逻辑。
        """
        if getattr(self, "_cleanup_state", "open") != "open":
            return
        # 级别门控：INFO 不会输出时，跳过昂贵的逐参数格式化（热路径优化）
        if self._info_level_no < self._effective_min_level_no():
            return
        args_str = [self._format_value(arg) for arg in args]
        kwargs_str = {k: self._format_value(v) for k, v in kwargs.items()}

        key = 'CALLING_ASYNC_FUNCTION' if is_async else 'CALLING_FUNCTION'
        self._logger_d2.info(
            self._msg(key, func=func_name, args=args_str, kwargs=kwargs_str)
        )

    def _log_end(self, func_name, result, duration, is_async=False):
        """
        记录函数调用结束的公共逻辑。
        """
        if getattr(self, "_cleanup_state", "open") != "open":
            return
        # 级别门控：INFO 不会输出时，跳过结果格式化（热路径优化）
        if self._info_level_no < self._effective_min_level_no():
            return
        result_str = self._format_value(result)
        duration_str = f"{duration:.6f}"

        key = 'ASYNC_FUNCTION_RETURNED' if is_async else 'FUNCTION_RETURNED'
        self._logger_d2.info(
            self._msg(key, func=func_name, result=result_str, duration=duration_str)
        )

    def _update_stats(
        self,
        level: str,
        level_no: Optional[int] = None,
        *,
        _prechecked: bool = False,
    ) -> None:
        """更新轻量级日志计数。"""
        if not self.enable_stats:
            return

        if not _prechecked:
            if level_no is None:
                resolved = self._lookup_level_no(level)
                if resolved is None:
                    return
                level_no = resolved

            # 级别门控：不会被任何 sink 输出的日志不计入统计
            if level_no < self._effective_min_level_no():
                return

        bucket = self._STANDARD_STAT_BUCKETS.get(level)
        if bucket is None:
            level_upper = level.upper()
            bucket = self._STANDARD_STAT_BUCKETS.get(level_upper)
            if bucket is None:
                if level_no is None:
                    level_no = self._safe_level_no(level)
                if level_no >= 40:
                    bucket = "error"
                elif level_no >= 30:
                    bucket = "warning"
                elif level_no >= 20:
                    bucket = "info"
                else:
                    bucket = "debug"

        with self._stats_lock:
            self._stats["total"] += 1
            self._stats[bucket] += 1

    def get_stats(self) -> Dict[str, Any]:
        """获取轻量级日志统计信息。"""
        current_time = datetime.now()
        
        with self._stats_lock:
            total = int(self._stats.get('total', 0))
            error = int(self._stats.get('error', 0))
            error_rate = (error / total) if total else 0.0
            stats = {
                'total': total,
                'error': error,
                'warning': int(self._stats.get('warning', 0)),
                'info': int(self._stats.get('info', 0)),
                'debug': int(self._stats.get('debug', 0)),
                'duration_seconds': max(0.0, (current_time - self._stats_start_time).total_seconds()),
                'error_rate': float(error_rate),
            }
            return stats
    
    def reset_stats(self) -> None:
        """重置统计信息"""
        with self._stats_lock:
            self._stats = {
                'total': 0,
                'error': 0,
                'warning': 0,
                'info': 0,
                'debug': 0,
            }
            self._stats_start_time = datetime.now()

    def __enter__(self):
        """支持 with 语句，自动管理资源生命周期"""
        self._ensure_open()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """退出 with 语句时自动清理资源"""
        self.cleanup()
        return False

    async def __aenter__(self):
        """Support ``async with`` for non-blocking shutdown."""
        self._ensure_open()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.aclose()
        return False

    def _has_enqueued_handlers(self) -> bool:
        return any(
            bool(getattr(handler, "_enqueue", False))
            for handler in getattr(self.logger._core, "handlers", {}).values()
        )

    async def _await_previous_shutdown_worker(self, deadline: Optional[float]) -> None:
        prev_done = self._shutdown_worker_done
        if prev_done is None or prev_done.is_set():
            return
        while not prev_done.is_set():
            remaining = self._remaining_timeout(deadline)
            if remaining is not None and remaining <= 0:
                raise TimeoutError(self._msg("ERR_SHUTDOWN_TIMEOUT_REACHED"))
            await asyncio.sleep(0.005 if remaining is None else min(0.005, remaining))

    def _wait_previous_shutdown_worker_sync(self, deadline: Optional[float]) -> None:
        prev_done = self._shutdown_worker_done
        if prev_done is None or prev_done.is_set():
            return
        remaining = self._remaining_timeout(deadline)
        if not prev_done.wait(timeout=remaining):
            raise TimeoutError(self._msg("ERR_SHUTDOWN_TIMEOUT_REACHED"))

    async def _run_in_worker(self, function, *args, deadline=None):
        """Run bounded blocking shutdown work without blocking the event loop."""
        await self._await_previous_shutdown_worker(deadline)
        remaining = self._remaining_timeout(deadline)
        if remaining is not None and remaining <= 0:
            raise TimeoutError(self._msg("ERR_SHUTDOWN_TIMEOUT_REACHED"))

        loop = asyncio.get_running_loop()
        future = loop.create_future()
        done_event = threading.Event()
        outcome: Dict[str, Any] = {}

        def _finish() -> None:
            if not future.done():
                future.set_result(None)

        def run() -> None:
            try:
                outcome["result"] = function(*args)
            except BaseException as exc:
                outcome["error"] = exc
            finally:
                done_event.set()
                try:
                    loop.call_soon_threadsafe(_finish)
                except RuntimeError:
                    pass

        worker = threading.Thread(
            target=run,
            daemon=True,
            name="yyds-logger-shutdown",
        )
        self._shutdown_worker_done = done_event
        try:
            worker.start()
        except BaseException:
            done_event.set()
            raise
        if remaining is None:
            await future
        else:
            try:
                await asyncio.wait_for(future, timeout=remaining)
            except asyncio.TimeoutError as exc:
                raise TimeoutError(self._msg("ERR_SHUTDOWN_TIMEOUT_REACHED")) from exc
        worker.join(timeout=0)
        if "error" in outcome:
            raise outcome["error"]
        return outcome.get("result")

    def _complete_alive_handlers(self, timeout: Optional[float] = None) -> Any:
        """Complete live enqueued handlers and collect async sink tasks during shutdown."""
        tasks: List[Any] = []
        deadline = None if timeout is None else monotonic() + max(0.0, float(timeout))
        core = self.logger._core
        with core.lock:
            handlers = core.handlers.copy()
        for handler in handlers.values():
            if not getattr(handler, "_enqueue", False) or getattr(handler, "writer_alive", False):
                if deadline is None:
                    handler.complete_queue()
                else:
                    handler.complete_queue(timeout=max(0.0, deadline - monotonic()))
            tasks.extend(handler.tasks_to_complete())

        class _ShutdownCompleter:
            _tasks = tasks

            def __await__(self):
                for task in tasks:
                    yield from task.__await__()

        return _ShutdownCompleter()

    async def _flush_async_internal(
        self,
        deadline: Optional[float],
        *,
        skip_dead_writers: bool = False,
    ) -> None:
        remaining = self._remaining_timeout(deadline)
        complete_fn = (
            self._complete_alive_handlers if skip_dead_writers else self.logger.complete
        )
        if self._has_enqueued_handlers():
            completer = await self._run_in_worker(
                complete_fn,
                remaining,
                deadline=deadline,
            )
        else:
            completer = complete_fn(timeout=remaining)
        if not getattr(completer, "_tasks", True):
            return
        remaining = self._remaining_timeout(deadline)
        if remaining is None:
            await completer
            return
        if remaining <= 0:
            for task in getattr(completer, "_tasks", ()):
                close_coro = getattr(task, "close", None)
                if callable(close_coro):
                    try:
                        close_coro()
                    except Exception:
                        pass
            raise TimeoutError(self._msg("ERR_SHUTDOWN_TIMEOUT_REACHED"))
        try:
            await asyncio.wait_for(completer, timeout=remaining)
        except asyncio.TimeoutError as exc:
            raise TimeoutError(self._msg("ERR_SHUTDOWN_TIMEOUT_REACHED")) from exc

    def flush(self) -> None:
        """排空当前实例的 enqueue 队列，但保留 logger 继续使用。"""
        self._ensure_open()
        if not self._has_enqueued_handlers():
            return
        self._run_complete(deadline=self._shutdown_deadline())

    async def flush_async(self) -> None:
        """Without blocking the event loop, drain queues and async sinks."""
        self._ensure_open()
        await self._flush_async_internal(self._shutdown_deadline())

    def close(self) -> None:
        """关闭 logger 并释放资源；cleanup() 的明确别名。"""
        self.cleanup()

    def _remove_all_handlers_sync(self, deadline: Optional[float]) -> None:
        self._remove_handlers(wait=False, strict=True, deadline=deadline)
        self._remove_remaining_handlers(strict=True, deadline=deadline)

    async def aclose(self) -> None:
        """Close the logger without blocking the running event loop."""
        action = self._claim_cleanup()
        if action == "closed":
            return
        if action == "wait":
            await self._wait_for_cleanup_async(self._shutdown_deadline())
            return

        deadline = self._shutdown_deadline()
        self._active_shutdown_deadline = deadline
        try:
            prepare_error = self._prepare_cleanup()
            await self._await_previous_shutdown_worker(deadline)
            if self._failed_handler_stops:
                await self._run_in_worker(
                    self._retry_failed_handler_stops,
                    True,
                    deadline=deadline,
                )
            await self._flush_async_internal(deadline, skip_dead_writers=True)
            if self._handler_ids or getattr(self.logger._core, "handlers", None):
                await self._run_in_worker(
                    self._remove_all_handlers_sync,
                    deadline,
                    deadline=deadline,
                )
            if prepare_error is not None:
                raise prepare_error
        except BaseException as exc:
            self._mark_cleanup_failed(exc)
            raise
        self._finish_cleanup()

    def cleanup(self) -> None:
        """清理资源，释放 enqueue 队列和信号灯。

        此方法是幂等的，多次调用安全（atexit + 手动调用不会冲突）。
        """
        self._cleanup()

    def _cleanup(self) -> None:
        action = self._claim_cleanup()
        if action == "closed":
            return
        if action == "wait":
            if self._cleanup_owner_thread_id == threading.get_ident():
                raise RuntimeError(self._msg("ERR_CLEANUP_REENTRANT"))
            self._wait_for_cleanup_sync(self._shutdown_deadline())
            return

        deadline = self._shutdown_deadline()
        self._active_shutdown_deadline = deadline
        try:
            prepare_error = self._prepare_cleanup()
            self._wait_previous_shutdown_worker_sync(deadline)
            self._retry_failed_handler_stops(strict=True)
            # wait=True drains managed queues before retiring their sinks.
            self._remove_handlers(wait=True, strict=True)
            self._remove_remaining_handlers(strict=True)
            if prepare_error is not None:
                raise prepare_error
        except BaseException as exc:
            self._mark_cleanup_failed(exc)
            raise
        self._finish_cleanup()

    def _claim_cleanup(self) -> str:
        with self._config_lock:
            state = getattr(self, "_cleanup_state", "open")
            if state == "closed":
                return "closed"
            if state == "closing":
                return "wait"
            self._cleanup_state = "closing"
            self._cleanup_owner_thread_id = threading.get_ident()
            self._cleanup_error = None
            self._cleanup_event.clear()
            return "owner"

    def _prepare_cleanup(self) -> Optional[BaseException]:
        first_error: Optional[BaseException] = None
        for restore_fn, resource_name in (
            (self._restore_exception_handler, "exception_hooks"),
            (self._restore_std_logging, "stdlib_logging"),
            (self._restore_signal_handlers, "signal_handlers"),
        ):
            try:
                restore_fn()
                self._release_global_resource(resource_name)
            except Exception as exc:
                if first_error is None:
                    first_error = exc
        return first_error

    def _wait_for_cleanup_sync(self, deadline: Optional[float]) -> None:
        remaining = self._remaining_timeout(deadline)
        if not self._cleanup_event.wait(timeout=remaining):
            raise TimeoutError(self._msg("ERR_SHUTDOWN_TIMEOUT_REACHED"))
        self._raise_waited_cleanup_error()

    @staticmethod
    def _wake_async_waiter(future: asyncio.Future) -> None:
        if not future.done():
            future.set_result(None)

    def _notify_async_waiters_locked(self) -> None:
        waiters = list(self._cleanup_async_waiters)
        self._cleanup_async_waiters.clear()
        for waiter_loop, waiter_future in waiters:
            try:
                waiter_loop.call_soon_threadsafe(self._wake_async_waiter, waiter_future)
            except RuntimeError:
                pass

    async def _wait_for_cleanup_async(self, deadline: Optional[float]) -> None:
        loop = asyncio.get_running_loop()
        waiter: Optional[asyncio.Future] = None
        with self._config_lock:
            if not self._cleanup_event.is_set():
                waiter = loop.create_future()
                self._cleanup_async_waiters.append((loop, waiter))
        if waiter is not None:
            try:
                remaining = self._remaining_timeout(deadline)
                if remaining is None:
                    await waiter
                elif remaining <= 0:
                    waiter.cancel()
                    raise TimeoutError(self._msg("ERR_SHUTDOWN_TIMEOUT_REACHED"))
                else:
                    try:
                        await asyncio.wait_for(waiter, timeout=remaining)
                    except asyncio.TimeoutError as exc:
                        raise TimeoutError(self._msg("ERR_SHUTDOWN_TIMEOUT_REACHED")) from exc
            finally:
                with self._config_lock:
                    try:
                        self._cleanup_async_waiters.remove((loop, waiter))
                    except ValueError:
                        pass
        self._raise_waited_cleanup_error()

    def _raise_waited_cleanup_error(self) -> None:
        with self._config_lock:
            if self._cleanup_state == "closed":
                return
            error = self._cleanup_error
        raise RuntimeError(self._msg("ERR_CLEANUP_FAILED")) from error

    def _mark_cleanup_failed(self, error: BaseException) -> None:
        with self._config_lock:
            self._cleanup_error = error
            self._cleanup_owner_thread_id = None
            self._cleanup_state = "failed"
            self._cleanup_event.set()
            self._notify_async_waiters_locked()

    def _finish_cleanup(self) -> None:
        # Only detach after every retryable cleanup phase has succeeded.
        # If a manual cleanup fails, the finalizer still gets a final chance.
        finalizer = getattr(self, "_finalizer", None)
        if finalizer is not None:
            try:
                finalizer.detach()
            except Exception:
                pass
        with self._config_lock:
            self._cleaned_up = True
            self._cleanup_error = None
            self._cleanup_owner_thread_id = None
            self._active_shutdown_deadline = None
            self._cleanup_state = "closed"
            self._cleanup_event.set()
            self._notify_async_waiters_locked()
        try:
            logging.getLogger(__name__).info(self._msg('CLEANUP_COMPLETED'))
        except Exception:
            pass
