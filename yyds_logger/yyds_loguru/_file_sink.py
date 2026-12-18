import collections
import datetime
import decimal
import fnmatch
import glob
import math
import numbers
import os
import re
import shutil
import string
import sys
import threading
import weakref
from functools import partial
from stat import ST_DEV, ST_INO

from . import _string_parsers as string_parsers
from ._ctime_functions import get_ctime, set_ctime
from ._datetime import aware_now


_FILE_LOCKS = weakref.WeakValueDictionary()
_FILE_LOCKS_GUARD = threading.Lock()
_COMPRESSION_TMP_RE = re.compile(r"\.tmp\.\d+\.\d+(?:\.\d+)?$")


def _after_fork_child_file_locks():
    _FILE_LOCKS.clear()
    _FILE_LOCKS_GUARD.release()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(
        before=_FILE_LOCKS_GUARD.acquire,
        after_in_parent=_FILE_LOCKS_GUARD.release,
        after_in_child=_after_fork_child_file_locks,
    )


def _get_file_lock(path):
    """Return a process-local lock shared by sinks targeting the same path."""
    key = os.path.abspath(str(path))
    with _FILE_LOCKS_GUARD:
        lock = _FILE_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _FILE_LOCKS[key] = lock
        return lock


def generate_rename_path(root, ext, creation_time):
    creation_datetime = datetime.datetime.fromtimestamp(creation_time)
    date = FileDateFormatter(creation_datetime)

    renamed_path = "{}.{}{}".format(root, date, ext)
    counter = 1

    while os.path.exists(renamed_path):
        counter += 1
        renamed_path = "{}.{}.{}{}".format(root, date, counter, ext)

    return renamed_path


class FileDateFormatter:
    def __init__(self, datetime=None):
        self.datetime = datetime or aware_now()

    def __format__(self, spec):
        if not spec:
            spec = "%Y-%m-%d_%H-%M-%S_%f"
        return self.datetime.__format__(spec)


class Compression:
    @staticmethod
    def add_compress(path_in, path_out, opener, **kwargs):
        with opener(path_out, **kwargs) as f_comp:
            f_comp.add(path_in, os.path.basename(path_in))

    @staticmethod
    def write_compress(path_in, path_out, opener, **kwargs):
        with opener(path_out, **kwargs) as f_comp:
            f_comp.write(path_in, os.path.basename(path_in))

    @staticmethod
    def copy_compress(path_in, path_out, opener, **kwargs):
        with open(path_in, "rb") as f_in:
            with opener(path_out, **kwargs) as f_out:
                shutil.copyfileobj(f_in, f_out, length=262144)

    @staticmethod
    def gzip_compress(path_in, path_out, *, compresslevel=6):
        import gzip

        with open(path_in, "rb") as f_in, open(path_out, "wb") as f_raw:
            with gzip.GzipFile(
                filename=os.path.basename(path_in),
                mode="wb",
                fileobj=f_raw,
                compresslevel=compresslevel,
            ) as f_out:
                shutil.copyfileobj(f_in, f_out, length=262144)

    @staticmethod
    def compression(path_in, ext, compress_function):
        path_out = "{}{}".format(path_in, ext)

        if os.path.exists(path_out):
            creation_time = get_ctime(path_out)
            root, ext_before = os.path.splitext(path_in)
            renamed_path = generate_rename_path(root, ext_before + ext, creation_time)
            os.rename(path_out, renamed_path)

        path_tmp = "{}.tmp.{}.{}".format(path_out, os.getpid(), threading.get_ident())
        counter = 1
        while os.path.exists(path_tmp):
            counter += 1
            path_tmp = "{}.tmp.{}.{}.{}".format(
                path_out, os.getpid(), threading.get_ident(), counter
            )

        try:
            compress_function(path_in, path_tmp)
            os.replace(path_tmp, path_out)
        except BaseException:
            if os.path.exists(path_tmp):
                try:
                    os.remove(path_tmp)
                except OSError:
                    pass
            raise
        os.remove(path_in)


class Retention:
    @staticmethod
    def retention_count(logs, number):
        dated_logs = []
        for log in logs:
            try:
                mtime = os.stat(log).st_mtime
            except OSError:
                continue
            dated_logs.append((-mtime, log))

        for _, log in sorted(dated_logs)[number:]:
            try:
                os.remove(log)
            except OSError:
                continue

    @staticmethod
    def retention_age(logs, seconds):
        t = datetime.datetime.now().timestamp()
        for log in logs:
            try:
                if os.stat(log).st_mtime <= t - seconds:
                    os.remove(log)
            except OSError:
                continue


class Rotation:
    @staticmethod
    def forward_day(t):
        return t + datetime.timedelta(days=1)

    @staticmethod
    def forward_weekday(t, weekday):
        while True:
            t += datetime.timedelta(days=1)
            if t.weekday() == weekday:
                return t

    @staticmethod
    def forward_interval(t, interval):
        return t + interval

    @staticmethod
    def rotation_size(message, file, size_limit):
        file.seek(0, 2)
        current_size = file.tell()
        if current_size <= 0:
            return False
        if message.isascii():
            msg_bytes = len(message)
        else:
            encoding = getattr(file, "encoding", None) or "utf-8"
            msg_bytes = len(message.encode(encoding, errors="replace"))
        return current_size + msg_bytes > size_limit

    class RotationTime:
        _FREQUENCIES = (
            string_parsers.Frequencies.hourly,
            string_parsers.Frequencies.daily,
            string_parsers.Frequencies.weekly,
            string_parsers.Frequencies.monthly,
            string_parsers.Frequencies.yearly,
        )

        def __init__(self, step_forward, time_init=None, *, weekday=None):
            self._step_forward = step_forward
            self._time_init = time_init
            if weekday is None and getattr(step_forward, "func", None) is Rotation.forward_weekday:
                weekday = step_forward.keywords.get("weekday")
            self._weekday = weekday
            self._limit = None

        def _advance_past(self, record_time):
            step = self._step_forward
            if step in self._FREQUENCIES:
                self._limit = step(record_time)
            elif step is Rotation.forward_day:
                delta_days = (record_time - self._limit).days
                if delta_days > 0:
                    self._limit = self._limit + datetime.timedelta(days=delta_days)
            elif getattr(step, "func", None) is Rotation.forward_weekday:
                delta_days = (record_time - self._limit).days
                if delta_days >= 7:
                    self._limit = self._limit + datetime.timedelta(weeks=delta_days // 7)
            elif getattr(step, "func", None) is Rotation.forward_interval:
                interval = step.keywords.get("interval")
                if interval is not None and interval.total_seconds() > 0:
                    steps = int((record_time - self._limit) // interval) + 1
                    self._limit = self._limit + interval * steps

            while self._limit <= record_time:
                self._limit = step(self._limit)

        def __call__(self, message, file):
            record_time = message.record["time"]

            if self._limit is None:
                filepath = os.path.realpath(file.name)
                creation_time = get_ctime(filepath)
                set_ctime(filepath, creation_time)
                start_time = datetime.datetime.fromtimestamp(
                    creation_time, tz=datetime.timezone.utc
                )

                time_init = self._time_init

                if time_init is None:
                    limit = start_time.astimezone(record_time.tzinfo).replace(tzinfo=None)
                    limit = self._step_forward(limit)
                else:
                    tzinfo = record_time.tzinfo if time_init.tzinfo is None else time_init.tzinfo
                    limit = start_time.astimezone(tzinfo).replace(
                        hour=time_init.hour,
                        minute=time_init.minute,
                        second=time_init.second,
                        microsecond=time_init.microsecond,
                    )

                    if limit <= start_time or (
                        self._weekday is not None and limit.weekday() != self._weekday
                    ):
                        limit = self._step_forward(limit)

                    if time_init.tzinfo is None:
                        limit = limit.replace(tzinfo=None)

                self._limit = limit

            if self._limit.tzinfo is None:
                record_time = record_time.replace(tzinfo=None)

            if record_time >= self._limit:
                self._advance_past(record_time)
                return True
            return False


class FileSink:
    def __init__(
        self,
        path,
        *,
        rotation=None,
        retention=None,
        compression=None,
        delay=False,
        watch=False,
        async_compression=False,
        mode="a",
        buffering=1,
        encoding="utf8",
        **kwargs
    ):
        self.encoding = encoding

        self._kwargs = {**kwargs, "mode": mode, "buffering": buffering, "encoding": self.encoding}
        self._path = os.path.abspath(os.fspath(path))
        self._lock = _get_file_lock(self._path)

        self._glob_patterns = self._make_glob_patterns(self._path)
        self._retention_dir, self._retention_name_regex = self._make_fast_retention_matcher(
            self._glob_patterns
        )
        self._rotation_function = self._make_rotation_function(rotation)
        self._retention_function = self._make_retention_function(retention)
        self._compression_function = self._make_compression_function(compression)

        self._fast_rotation_fn = None
        self._size_limit = None
        if getattr(self._rotation_function, "func", None) is Rotation.rotation_size:
            self._fast_rotation_fn = self._rotation_function
            self._size_limit = self._rotation_function.keywords.get("size_limit")
        self._is_utf8 = str(self.encoding).lower().replace("_", "-") in {"utf8", "utf-8"}
        try:
            self._bom_len = 0 if self._is_utf8 else len("".encode(self.encoding))
        except LookupError:
            self._bom_len = 0

        self._file = None
        self._file_path = None
        self._file_size = 0

        self._watch = watch
        self._file_dev = -1
        self._file_ino = -1

        self._async_compression = bool(async_compression)
        self._bg_lock = threading.Lock()
        self._bg_cond = threading.Condition(self._bg_lock)
        self._bg_queue = collections.deque()
        self._bg_in_flight = None
        self._bg_pending_paths = set()
        self._bg_thread = None
        self._bg_pid = None
        self._bg_stopped = False
        self._bg_error_callback = None
        self._retention_lock = threading.Lock()

        if not delay:
            with self._lock:
                path = self._create_path()
                self._create_dirs(path)
                self._create_file(path)

    def _message_byte_len(self, message):
        if self._is_utf8 and message.isascii():
            return len(message)
        size = len(message.encode(self.encoding, errors="replace"))
        if self._bom_len:
            size -= self._bom_len
        return size

    def _advance_file_size(self, payload_bytes, text):
        bom = self._bom_len if (self._bom_len and self._file_size == 0 and text) else 0
        self._file_size += payload_bytes + bom

    def _should_rotate_size(self, msg_bytes):
        return self._file_size > 0 and (self._file_size + msg_bytes > self._size_limit)

    def _sync_file_size(self):
        if self._size_limit is None or self._file is None:
            return
        try:
            self._file_size = os.fstat(self._file.fileno()).st_size
        except OSError:
            try:
                self._file.seek(0, 2)
                self._file_size = self._file.tell()
            except OSError:
                pass

    def _write_one_unlocked(self, message, *, _skip_watch=False):
        if self._file is None:
            path = self._create_path()
            self._create_dirs(path)
            self._create_file(path)

        if self._watch and not _skip_watch:
            self._reopen_if_needed()

        if (
            self._size_limit is not None
            and self._rotation_function is self._fast_rotation_fn
        ):
            msg_bytes = self._message_byte_len(message)
            post_rotate_error = None
            if self._should_rotate_size(msg_bytes):
                try:
                    self._terminate_file(is_rotating=True)
                except Exception as exc:
                    if self._file is None:
                        raise
                    post_rotate_error = exc
            try:
                self._file.write(message)
            except OSError:
                self._sync_file_size()
                raise
            self._advance_file_size(msg_bytes, message)
            if post_rotate_error is not None:
                raise post_rotate_error
            return

        post_rotate_error = None
        if self._rotation_function is not None and self._rotation_function(message, self._file):
            try:
                self._terminate_file(is_rotating=True)
            except Exception as exc:
                if self._file is None:
                    raise
                post_rotate_error = exc

        try:
            self._file.write(message)
        except OSError:
            self._sync_file_size()
            raise
        if self._size_limit is not None:
            self._advance_file_size(self._message_byte_len(message), message)
        if post_rotate_error is not None:
            raise post_rotate_error

    def write(self, message):
        with self._lock:
            self._write_one_unlocked(message)

    def _batch_under_time_limit(self, messages, rot_time):
        limit = rot_time._limit
        if limit is None:
            return False
        if limit.tzinfo is None:
            return all(m.record["time"].replace(tzinfo=None) < limit for m in messages)
        return all(m.record["time"] < limit for m in messages)

    def write_batch(self, messages):
        """Write multiple formatted messages under one file lock."""
        if not messages:
            return
        with self._lock:
            if self._file is None:
                path = self._create_path()
                self._create_dirs(path)
                self._create_file(path)

            if self._watch:
                self._reopen_if_needed()

            if self._rotation_function is None:
                self._file.write("".join(messages))
                return

            if (
                self._size_limit is not None
                and self._rotation_function is self._fast_rotation_fn
            ):
                combined = "".join(messages)
                payload_bytes = self._message_byte_len(combined)
                bom = self._bom_len if (self._bom_len and self._file_size == 0 and combined) else 0
                total_bytes = payload_bytes + bom
                if self._file_size + total_bytes <= self._size_limit:
                    try:
                        self._file.write(combined)
                    except OSError:
                        self._sync_file_size()
                        raise
                    self._file_size += total_bytes
                    return

            start_idx = 0
            if isinstance(self._rotation_function, Rotation.RotationTime):
                rot_time = self._rotation_function
                if rot_time._limit is None:
                    try:
                        self._write_one_unlocked(messages[0], _skip_watch=True)
                    except Exception as exc:
                        try:
                            exc._batch_index = 0
                        except Exception:
                            pass
                        raise
                    start_idx = 1
                    if start_idx >= len(messages):
                        return
                remaining = messages[start_idx:] if start_idx else messages
                if self._batch_under_time_limit(remaining, rot_time):
                    self._file.write("".join(remaining))
                    return

            for idx in range(start_idx, len(messages)):
                try:
                    self._write_one_unlocked(messages[idx], _skip_watch=True)
                except Exception as exc:
                    try:
                        exc._batch_index = idx
                    except Exception:
                        pass
                    raise

    def stop(self):
        with self._lock:
            if self._watch:
                self._reopen_if_needed()

            self._terminate_file(is_rotating=False)
        self._drain_bg_worker()

    def _discard_after_fork(self):
        """Close inherited parent FD in a forked child without flushing parent buffers."""
        file_obj = self._file
        self._file = None
        self._file_path = None
        self._file_size = 0
        self._file_dev = -1
        self._file_ino = -1
        self._bg_error_callback = None
        self._bg_thread = None
        self._bg_queue = collections.deque()
        self._bg_in_flight = None
        self._bg_pending_paths = set()
        self._bg_stopped = True
        self._retention_lock = threading.Lock()
        if file_obj is not None:
            try:
                fd = file_obj.fileno()
            except Exception:
                fd = None
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
                # Immediately mark the Python wrapper closed while fd is not yet reused
                # so later GC cannot close a recycled file descriptor.
                try:
                    file_obj.close()
                except Exception:
                    pass

    @property
    def pending_compressions(self):
        if not self._async_compression or self._bg_pid != os.getpid():
            return 0
        with self._bg_lock:
            queued = sum(1 for item in self._bg_queue if item is not None)
            return queued + (1 if self._bg_in_flight is not None else 0)

    def tasks_to_complete(self):
        return []

    def _create_path(self):
        path = self._path.format_map({"time": FileDateFormatter()})
        return os.path.abspath(path)

    def _create_dirs(self, path):
        dirname = os.path.dirname(path)
        os.makedirs(dirname, exist_ok=True)

    def _create_file(self, path):
        self._file = open(path, **self._kwargs)
        self._file_path = path
        if self._size_limit is not None:
            try:
                self._file_size = os.fstat(self._file.fileno()).st_size
            except OSError:
                self._file.seek(0, 2)
                self._file_size = self._file.tell()
        else:
            self._file_size = 0

        if self._watch:
            fileno = self._file.fileno()
            result = os.fstat(fileno)
            self._file_dev = result[ST_DEV]
            self._file_ino = result[ST_INO]

    def _close_file(self):
        self._file.flush()
        self._file.close()

        self._file = None
        self._file_path = None
        self._file_size = 0
        self._file_dev = -1
        self._file_ino = -1

    def _reopen_if_needed(self):
        # Implemented based on standard library:
        # https://github.com/python/cpython/blob/cb589d1b/Lib/logging/handlers.py#L486
        if not self._file:
            return

        filepath = self._file_path

        try:
            result = os.stat(filepath)
        except FileNotFoundError:
            result = None

        if not result or result[ST_DEV] != self._file_dev or result[ST_INO] != self._file_ino:
            self._protect_bg_path(filepath)
            try:
                self._close_file()
                self._create_dirs(filepath)
                self._create_file(filepath)
            finally:
                self._clear_bg_pending_paths()
        elif self._size_limit is not None and result.st_size < self._file_size:
            self._file_size = result.st_size

    def _protect_bg_path(self, path):
        if path is not None and self._async_compression and self._bg_pid == os.getpid():
            with self._bg_lock:
                self._bg_pending_paths.add(os.path.normcase(os.path.abspath(path)))

    def _clear_bg_pending_paths(self):
        if self._async_compression and self._bg_pid == os.getpid():
            with self._bg_lock:
                self._bg_pending_paths.clear()

    def _terminate_file(self, *, is_rotating=False):
        old_path = self._file_path
        new_path = None
        protected = False

        if old_path is not None and (is_rotating or self._rotation_function is not None):
            self._protect_bg_path(old_path)
            protected = True

        try:
            if self._file is not None:
                self._close_file()

            if is_rotating:
                new_path = self._create_path()
                self._create_dirs(new_path)
                self._protect_bg_path(new_path)

                if new_path == old_path:
                    try:
                        creation_time = get_ctime(old_path)
                        root, ext = os.path.splitext(old_path)
                        renamed_path = generate_rename_path(root, ext, creation_time)
                        self._protect_bg_path(renamed_path)
                        os.rename(old_path, renamed_path)
                        old_path = renamed_path
                    except FileNotFoundError:
                        # External rotator (e.g. logrotate) already moved/removed old_path;
                        # still open the fresh active file so the triggering record is not lost.
                        old_path = None

                self._create_file(new_path)
                set_ctime(new_path, datetime.datetime.now().timestamp())

            if is_rotating or self._rotation_function is None:
                if (
                    is_rotating
                    and self._async_compression
                    and not sys.is_finalizing()
                    and (self._compression_function is not None or self._retention_function is not None)
                ):
                    if self._enqueue_post_rotation(old_path, new_path, is_rotating):
                        protected = False
                        return
                # Running synchronously: keep old_path protected during compression, then
                # release transitional paths before retention runs (active file is already
                # protected via self._file_path and new_path).
                self._run_post_rotation(
                    old_path,
                    new_path,
                    is_rotating,
                    clear_pending_paths=protected,
                )
                protected = False
        finally:
            # On stop() with rotation enabled (is_rotating=False), keep the closed final
            # active file protected until _drain_bg_worker() finishes any queued jobs.
            if protected and (is_rotating or self._rotation_function is None):
                self._clear_bg_pending_paths()

    @staticmethod
    def _make_fast_retention_matcher(glob_patterns):
        if not glob_patterns:
            return None, None
        dirs = {os.path.dirname(p) for p in glob_patterns}
        if len(dirs) != 1:
            return None, None
        single_dir = next(iter(dirs))
        if not single_dir or glob.has_magic(single_dir):
            return None, None
        # Only use single-scandir fast path when no pattern escapes magic characters
        # in the directory path; glob.escape wraps magic chars in [...], so has_magic()
        # already safely falls back to glob.glob() for directory paths containing *?[.
        name_regexes = [
            fnmatch.translate(os.path.normcase(os.path.basename(p))) for p in glob_patterns
        ]
        combined = re.compile("|".join("(?:%s)" % r for r in name_regexes))
        return single_dir, combined

    def _collect_retention_logs(self, new_path, is_rotating):
        normcase = os.path.normcase
        abspath = os.path.abspath

        # Scan the directory FIRST, then snapshot the excluded paths set.
        # Every new or transitional file is registered in _bg_pending_paths /
        # _file_path / _bg_queue / _bg_in_flight before it appears on disk, so
        # snapshotting exclusions *after* the scan closes the TOCTOU window
        # where a concurrent rotation creates a file mid-scan and retention
        # deletes it before compression runs.
        if self._retention_dir is not None and self._retention_name_regex is not None:
            candidates = []
            matcher = self._retention_name_regex.match
            try:
                with os.scandir(self._retention_dir) as entries:
                    for entry in entries:
                        name = entry.name
                        if _COMPRESSION_TMP_RE.search(name):
                            continue
                        if not matcher(normcase(name)):
                            continue
                        try:
                            if not entry.is_file():
                                continue
                        except OSError:
                            continue
                        candidates.append(entry.path)
            except OSError:
                return []
        else:
            candidates = list(
                {
                    file
                    for pattern in self._glob_patterns
                    for file in glob.glob(pattern)
                    if not _COMPRESSION_TMP_RE.search(os.path.basename(file))
                    and os.path.isfile(file)
                }
            )

        excluded = set()
        if is_rotating and new_path is not None:
            excluded.add(normcase(abspath(new_path)))
        if self._async_compression and self._bg_pid == os.getpid():
            with self._bg_lock:
                excluded.update(self._bg_pending_paths)
                active_path = self._file_path
                if active_path is not None:
                    excluded.add(normcase(abspath(active_path)))
                if self._bg_in_flight is not None:
                    excluded.add(normcase(abspath(self._bg_in_flight)))
                for item in self._bg_queue:
                    if item is None:
                        continue
                    if item[0] is not None:
                        excluded.add(normcase(abspath(item[0])))
                    if item[1] is not None:
                        excluded.add(normcase(abspath(item[1])))
        else:
            active_path = self._file_path
            if active_path is not None:
                excluded.add(normcase(abspath(active_path)))

        return [path for path in candidates if normcase(abspath(path)) not in excluded]

    def _run_post_rotation(
        self,
        old_path,
        new_path,
        is_rotating,
        *,
        retention_lock=None,
        clear_in_flight_cond=None,
        clear_pending_paths=False,
    ):
        compression_error = None
        if self._compression_function is not None and old_path is not None:
            try:
                self._compression_function(old_path)
            except Exception as exc:
                compression_error = exc

        if clear_in_flight_cond is not None:
            with clear_in_flight_cond:
                if self._bg_in_flight == old_path:
                    self._bg_in_flight = None
        if clear_pending_paths:
            self._clear_bg_pending_paths()

        if self._retention_function is not None:
            if retention_lock is None and self._async_compression and self._bg_pid == os.getpid():
                retention_lock = self._retention_lock
            if retention_lock is not None:
                with retention_lock:
                    logs = self._collect_retention_logs(new_path, is_rotating)
                    self._retention_function(logs)
            else:
                logs = self._collect_retention_logs(new_path, is_rotating)
                self._retention_function(logs)

        if compression_error is not None:
            raise compression_error

    def _notify_bg_error(self, exc):
        callback = self._bg_error_callback
        if isinstance(callback, weakref.ReferenceType):
            callback = callback()
        if callback is not None:
            try:
                callback(exc)
            except Exception:
                pass

    def _bg_worker(self, queue_obj, cond_obj, retention_lock):
        while True:
            with cond_obj:
                while not queue_obj:
                    cond_obj.wait()
                item = queue_obj.popleft()
                if item is None:
                    self._bg_in_flight = None
                    return
                self._bg_in_flight = item[0]
            old_path, new_path, is_rotating = item
            try:
                self._run_post_rotation(
                    old_path,
                    new_path,
                    is_rotating,
                    retention_lock=retention_lock,
                    clear_in_flight_cond=cond_obj,
                )
            except Exception as exc:
                self._notify_bg_error(exc)
            finally:
                with cond_obj:
                    if self._bg_in_flight == old_path:
                        self._bg_in_flight = None

    def _enqueue_post_rotation(self, old_path, new_path, is_rotating):
        pid = os.getpid()
        if self._bg_pid != pid:
            self._bg_lock = threading.Lock()
            self._bg_cond = threading.Condition(self._bg_lock)
            self._bg_queue = collections.deque()
            self._bg_in_flight = None
            self._bg_pending_paths = set()
            self._bg_thread = None
            self._bg_stopped = False
            self._bg_pid = pid
            self._retention_lock = threading.Lock()
        with self._bg_cond:
            if self._bg_stopped or len(self._bg_queue) >= 32:
                return False
            self._bg_queue.append((old_path, new_path, is_rotating))
            if self._bg_thread is None or not self._bg_thread.is_alive():
                worker = threading.Thread(
                    target=self._bg_worker,
                    args=(self._bg_queue, self._bg_cond, self._retention_lock),
                    daemon=True,
                    name="loguru-compress",
                )
                try:
                    worker.start()
                except RuntimeError:
                    self._bg_queue.pop()
                    return False
                self._bg_thread = worker
            self._bg_pending_paths.clear()
            self._bg_cond.notify()
            return True

    def _drain_bg_worker(self):
        if self._bg_pid != os.getpid():
            return
        worker = None
        with self._bg_cond:
            self._bg_stopped = True
            worker = self._bg_thread
            if worker is not None and worker.is_alive() and not sys.is_finalizing():
                self._bg_queue.append(None)
                self._bg_cond.notify_all()
            else:
                worker = None
        if worker is not None:
            worker.join()
            self._clear_bg_pending_paths()
            return
        try:
            while True:
                with self._bg_cond:
                    item = None
                    while self._bg_queue:
                        candidate = self._bg_queue.popleft()
                        if candidate is not None:
                            item = candidate
                            break
                    if item is None:
                        return
                    self._bg_in_flight = item[0]
                old_path, new_path, is_rotating = item
                try:
                    self._run_post_rotation(
                        old_path,
                        new_path,
                        is_rotating,
                        clear_in_flight_cond=self._bg_cond,
                    )
                except Exception as exc:
                    self._notify_bg_error(exc)
                finally:
                    with self._bg_cond:
                        if self._bg_in_flight == old_path:
                            self._bg_in_flight = None
        finally:
            self._clear_bg_pending_paths()

    @staticmethod
    def _make_glob_patterns(path):
        formatter = string.Formatter()
        tokens = formatter.parse(path)
        escaped = "".join(glob.escape(text) + "*" * (name is not None) for text, name, *_ in tokens)

        root, ext = os.path.splitext(escaped)

        if not ext:
            return [escaped, escaped + ".*"]

        return [escaped, escaped + ".*", root + ".*" + ext, root + ".*" + ext + ".*"]

    @staticmethod
    def _make_rotation_function(rotation):
        if rotation is None:
            return None
        if isinstance(rotation, str):
            size = string_parsers.parse_size(rotation)
            if size is not None:
                return FileSink._make_rotation_function(size)
            interval = string_parsers.parse_duration(rotation)
            if interval is not None:
                return FileSink._make_rotation_function(interval)
            frequency = string_parsers.parse_frequency(rotation)
            if frequency is not None:
                return Rotation.RotationTime(frequency)
            daytime = string_parsers.parse_daytime(rotation)
            if daytime is not None:
                day, time = daytime
                if day is None:
                    return FileSink._make_rotation_function(time)
                if time is None:
                    time = datetime.time(0, 0, 0)
                step_forward = partial(Rotation.forward_weekday, weekday=day)
                return Rotation.RotationTime(step_forward, time, weekday=day)
            raise ValueError("Cannot parse rotation from: '%s'" % rotation)
        if isinstance(rotation, bool):
            raise ValueError("Invalid rotation: boolean values are not supported")
        if isinstance(rotation, (numbers.Real, decimal.Decimal)):
            if not math.isfinite(float(rotation)) or rotation <= 0:
                raise ValueError("Invalid rotation size: must be a positive finite number")
            return partial(Rotation.rotation_size, size_limit=rotation)
        if isinstance(rotation, datetime.time):
            return Rotation.RotationTime(Rotation.forward_day, rotation)
        if isinstance(rotation, datetime.timedelta):
            if rotation.total_seconds() <= 0:
                raise ValueError("Invalid rotation interval: must be positive")
            step_forward = partial(Rotation.forward_interval, interval=rotation)
            return Rotation.RotationTime(step_forward)
        if callable(rotation):
            return rotation
        raise TypeError("Cannot infer rotation for objects of type: '%s'" % type(rotation).__name__)

    @staticmethod
    def _make_retention_function(retention):
        if retention is None:
            return None
        if isinstance(retention, str):
            interval = string_parsers.parse_duration(retention)
            if interval is None:
                raise ValueError("Cannot parse retention from: '%s'" % retention)
            return FileSink._make_retention_function(interval)
        if isinstance(retention, bool):
            raise ValueError("Invalid retention: boolean values are not supported")
        if isinstance(retention, int):
            if retention < 0:
                raise ValueError("Invalid retention count: must be a non-negative integer")
            return partial(Retention.retention_count, number=retention)
        if isinstance(retention, datetime.timedelta):
            if retention.total_seconds() < 0:
                raise ValueError("Invalid retention duration: must be non-negative")
            return partial(Retention.retention_age, seconds=retention.total_seconds())
        if callable(retention):
            return retention
        raise TypeError(
            "Cannot infer retention for objects of type: '%s'" % type(retention).__name__
        )

    @staticmethod
    def _make_compression_function(compression):
        if compression is None:
            return None
        if isinstance(compression, str):
            ext = compression.strip().lstrip(".")

            if ext == "gz":
                import gzip  # noqa: F401 - ensure stdlib gzip is available upfront

                compress = partial(Compression.gzip_compress, compresslevel=6)
            elif ext == "bz2":
                import bz2

                compress = partial(Compression.copy_compress, opener=bz2.open, mode="wb")

            elif ext == "xz":
                import lzma

                compress = partial(
                    Compression.copy_compress, opener=lzma.open, mode="wb", format=lzma.FORMAT_XZ
                )

            elif ext == "lzma":
                import lzma

                compress = partial(
                    Compression.copy_compress, opener=lzma.open, mode="wb", format=lzma.FORMAT_ALONE
                )
            elif ext == "tar":
                import tarfile

                compress = partial(Compression.add_compress, opener=tarfile.open, mode="w:")
            elif ext == "tar.gz":
                import gzip  # noqa: F401
                import tarfile

                compress = partial(Compression.add_compress, opener=tarfile.open, mode="w:gz")
            elif ext == "tar.bz2":
                import bz2
                import tarfile

                compress = partial(Compression.add_compress, opener=tarfile.open, mode="w:bz2")

            elif ext == "tar.xz":
                import lzma
                import tarfile

                compress = partial(Compression.add_compress, opener=tarfile.open, mode="w:xz")
            elif ext == "zip":
                import zipfile

                compress = partial(
                    Compression.write_compress,
                    opener=zipfile.ZipFile,
                    mode="w",
                    compression=zipfile.ZIP_DEFLATED,
                )
            else:
                raise ValueError("Invalid compression format: '%s'" % ext)

            return partial(Compression.compression, ext="." + ext, compress_function=compress)
        if callable(compression):
            return compression
        raise TypeError(
            "Cannot infer compression for objects of type: '%s'" % type(compression).__name__
        )
