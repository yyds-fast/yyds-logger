import sys
import traceback
from time import monotonic

from ._locks_machinery import create_handler_lock


class ErrorInterceptor:
    def __init__(self, should_catch, handler_id, *, max_per_window=5, window_seconds=1.0):
        self._should_catch = should_catch
        self._handler_id = handler_id
        self._max_per_window = max_per_window
        self._window_seconds = window_seconds
        self._rate_lock = create_handler_lock()
        self._window_start = 0.0
        self._window_count = 0
        self._suppressed = 0

    def should_catch(self):
        return self._should_catch

    def _allow_print(self):
        now = monotonic()
        with self._rate_lock:
            if now - self._window_start >= self._window_seconds:
                suppressed = self._suppressed
                self._window_start = now
                self._window_count = 1
                self._suppressed = 0
                return True, suppressed
            if self._window_count < self._max_per_window:
                self._window_count += 1
                return True, 0
            self._suppressed += 1
            return False, 0

    def print(self, record=None, *, exception=None):
        if not sys.stderr:
            return

        allowed, suppressed = self._allow_print()
        if not allowed:
            return

        if exception is None:
            type_, value, traceback_ = sys.exc_info()
        else:
            type_, value, traceback_ = (type(exception), exception, exception.__traceback__)

        try:
            if suppressed > 0:
                sys.stderr.write(
                    "--- Suppressed %d repeated logging errors in Loguru Handler #%d ---\n"
                    % (suppressed, self._handler_id)
                )
            sys.stderr.write("--- Logging error in Loguru Handler #%d ---\n" % self._handler_id)
            try:
                record_repr = str(record)
            except Exception:
                record_repr = "/!\\ Unprintable record /!\\"
            sys.stderr.write("Record was: %s\n" % record_repr)
            traceback.print_exception(type_, value, traceback_, None, sys.stderr)
            sys.stderr.write("--- End of logging error ---\n")
        except (OSError, ValueError):
            pass
        finally:
            del type_, value, traceback_

    def __getstate__(self):
        state = self.__dict__.copy()
        state["_rate_lock"] = None
        state["_window_start"] = 0.0
        state["_window_count"] = 0
        state["_suppressed"] = 0
        return state

    def __setstate__(self, state):
        self.__dict__.update(state)
        self._rate_lock = create_handler_lock()
