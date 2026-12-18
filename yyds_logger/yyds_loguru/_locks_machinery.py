import os
import threading
import weakref

if not hasattr(os, "register_at_fork"):

    def create_logger_lock():
        return threading.Lock()

    def create_handler_lock():
        return threading.Lock()

    def create_leaf_lock():
        return threading.Lock()

else:
    # While forking, we need to sanitize all locks to make sure the child process doesn't run into
    # a deadlock (if a lock already acquired is inherited) and to protect sink from corrupted state.
    # Always acquire locks in a strict 3-tier DAG order matching runtime nesting:
    #   Tier 1: logger_locks (Core.lock)
    #   Tier 2: handler_locks (Handler._lock, Handler._queue_lock)
    #   Tier 3: leaf_locks (_counter_lock, _rate_lock, _flush_state_lock, AsyncSink._lock, ...)
    #   Finally: _registry_lock (since Logger.add / fork reinit acquire _registry_lock while holding
    #   Tier 1 or Tier 2 locks).

    logger_locks = weakref.WeakSet()
    handler_locks = weakref.WeakSet()
    leaf_locks = weakref.WeakSet()
    _registry_lock = threading.Lock()
    _registry_gen = 0
    _acquired_before_fork = []

    def acquire_locks():
        while True:
            with _registry_lock:
                gen = _registry_gen
                tiers = (list(logger_locks), list(handler_locks), list(leaf_locks))

            acquired = []
            try:
                for tier in tiers:
                    for lock in tier:
                        lock.acquire()
                        acquired.append(lock)
                _registry_lock.acquire()
            except BaseException:
                for lock in reversed(acquired):
                    lock.release()
                raise

            if _registry_gen == gen:
                _acquired_before_fork.clear()
                _acquired_before_fork.extend(acquired)
                return

            # A new lock was registered while acquiring the snapshot; release in
            # reverse order and retry so the newly added lock is also sanitized.
            _registry_lock.release()
            for lock in reversed(acquired):
                lock.release()

    def release_locks():
        try:
            _registry_lock.release()
        finally:
            try:
                for lock in reversed(_acquired_before_fork):
                    lock.release()
            finally:
                _acquired_before_fork.clear()

    os.register_at_fork(
        before=acquire_locks,
        after_in_parent=release_locks,
        after_in_child=release_locks,
    )

    def create_logger_lock():
        global _registry_gen
        lock = threading.Lock()
        with _registry_lock:
            logger_locks.add(lock)
            _registry_gen += 1
        return lock

    def create_handler_lock():
        global _registry_gen
        lock = threading.Lock()
        with _registry_lock:
            handler_locks.add(lock)
            _registry_gen += 1
        return lock

    def create_leaf_lock():
        global _registry_gen
        lock = threading.Lock()
        with _registry_lock:
            leaf_locks.add(lock)
            _registry_gen += 1
        return lock
