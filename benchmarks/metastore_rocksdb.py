"""Embedded, WAL-synchronous RocksDB TransactionDB adapter for metastore_bench."""
import contextlib
import ctypes as ct
import os


class RocksError(RuntimeError):
    pass


class RocksDatabase:
    """One TransactionDB per trial. Each caller owns its transaction and read options."""

    def __init__(self, directory):
        # The C ABI also works with a distribution-built librocksdb. Only RocksDB trials load it.
        lib = ct.CDLL(os.environ.get("KYTE_BENCH_ROCKSDB_LIBRARY", "librocksdb.so"))
        ptr, size, buf, flag = ct.c_void_p, ct.c_size_t, ct.c_char_p, ct.c_ubyte
        error, length = ct.POINTER(ptr), ct.POINTER(size)
        signatures = {
            "free": (None, ptr),
            "options_create": (ptr,), "options_destroy": (None, ptr),
            "options_set_create_if_missing": (None, ptr, flag),
            "options_set_compression": (None, ptr, ct.c_int),
            "transactiondb_options_create": (ptr,), "transactiondb_options_destroy": (None, ptr),
            "transactiondb_open": (ptr, ptr, ptr, buf, error), "transactiondb_close": (None, ptr),
            "transactiondb_create_snapshot": (ptr, ptr), "transactiondb_release_snapshot": (None, ptr, ptr),
            "writeoptions_create": (ptr,), "writeoptions_destroy": (None, ptr),
            "writeoptions_set_sync": (None, ptr, flag),
            "transaction_options_create": (ptr,), "transaction_options_destroy": (None, ptr),
            "transaction_options_set_lock_timeout": (None, ptr, ct.c_int64),
            "readoptions_create": (ptr,), "readoptions_destroy": (None, ptr),
            "readoptions_set_snapshot": (None, ptr, ptr),
            "transaction_begin": (ptr, ptr, ptr, ptr, ptr), "transaction_destroy": (None, ptr),
            "transaction_commit": (None, ptr, error), "transaction_rollback": (None, ptr, error),
            "transaction_get": (ptr, ptr, ptr, buf, size, length, error),
            "transaction_get_for_update": (ptr, ptr, ptr, buf, size, length, flag, error),
            "transaction_put": (None, ptr, buf, size, buf, size, error),
            "transaction_create_iterator": (ptr, ptr, ptr), "iter_destroy": (None, ptr),
            "iter_seek_to_first": (None, ptr), "iter_seek_for_prev": (None, ptr, buf, size),
            "iter_valid": (flag, ptr), "iter_next": (None, ptr), "iter_get_error": (None, ptr, error),
            "iter_key": (ptr, ptr, length), "iter_value": (ptr, ptr, length),
        }
        for name, (output, *inputs) in signatures.items():
            fn = getattr(lib, "rocksdb_" + name)
            fn.restype, fn.argtypes = output, inputs
            setattr(self, name, fn)

        opts = self.options_create()
        db_opts = self.transactiondb_options_create()
        try:
            self.options_set_create_if_missing(opts, 1)
            self.options_set_compression(opts, 0)  # Synthetic payloads repeat across keys within an SST block.
            self.db = self.checked(self.transactiondb_open, opts, db_opts, os.fsencode(directory))
        finally:
            self.transactiondb_options_destroy(db_opts)
            self.options_destroy(opts)
        self.writes = self.writeoptions_create()
        self.writeoptions_set_sync(self.writes, 1)  # WAL is enabled by default.
        self.txopts = self.transaction_options_create()
        self.transaction_options_set_lock_timeout(self.txopts, 1000)

    def checked(self, function, *args):
        error = ct.c_void_p()
        result = function(*args, ct.byref(error))
        if error.value:
            try:
                raise RocksError(ct.string_at(error).decode(errors="replace"))
            finally:
                self.free(error)
        return result

    def close(self):
        self.transaction_options_destroy(self.txopts)
        self.writeoptions_destroy(self.writes)
        self.transactiondb_close(self.db)


class RocksCatalog:
    def __init__(self, store):
        self.s = store
        self.reads = store.readoptions_create()
        self.tx = self.view = None

    def begin(self):
        if self.tx is None:
            self.tx = self.s.transaction_begin(self.s.db, self.s.writes, self.s.txopts, None)
        return self.tx

    def snapshot(self):
        assert self.tx is None
        self.view = self.s.transactiondb_create_snapshot(self.s.db)
        self.s.readoptions_set_snapshot(self.reads, self.view)
        self.begin()

    def get(self, k, lock=True):
        n = ct.c_size_t()
        args = (self.begin(), self.reads, k, len(k), ct.byref(n))
        p = (self.s.checked(self.s.transaction_get_for_update, *args, 1) if lock else
             self.s.checked(self.s.transaction_get, *args))
        if p is None:
            return None
        try:
            return ct.string_at(p, n.value)
        finally:
            self.s.free(p)

    def put(self, k, value):
        assert self.view is None
        self.s.checked(self.s.transaction_put, self.begin(), k, len(k), value, len(value))

    def claim(self, k, value):
        # GetForUpdate holds this exact key (including an absent key) until commit or rollback.
        if self.get(k) is not None:
            return False
        self.put(k, value)
        return True

    def new(self, rows):
        for k, value in rows:
            if not self.claim(k, value):
                raise ValueError("collision in immutable catalog keys")

    @contextlib.contextmanager
    def iterator(self):
        it = self.s.transaction_create_iterator(self.begin(), self.reads)
        try:
            yield it
            self.s.checked(self.s.iter_get_error, it)
        finally:
            self.s.iter_destroy(it)

    @staticmethod
    def field(function, it):
        size = ct.c_size_t()
        data = function(it, ct.byref(size))
        return ct.string_at(data, size.value)

    def last(self, lo, hi):
        with self.iterator() as it:
            self.s.iter_seek_for_prev(it, hi, len(hi))
            if self.s.iter_valid(it) and self.field(self.s.iter_key, it) >= lo:
                return self.field(self.s.iter_value, it)
        return None

    def scan(self):
        rows = {}
        with self.iterator() as it:
            self.s.iter_seek_to_first(it)
            while self.s.iter_valid(it):
                rows[self.field(self.s.iter_key, it)] = self.field(self.s.iter_value, it)
                self.s.iter_next(it)
        return rows

    def reset(self):
        if self.tx is not None:
            self.s.transaction_destroy(self.tx)
            self.tx = None
        if self.view is not None:
            self.s.readoptions_set_snapshot(self.reads, None)
            self.s.transactiondb_release_snapshot(self.s.db, self.view)
            self.view = None

    def commit(self):
        # Releasing a read-only view needs no WAL submission or synchronization.
        if self.tx is not None and self.view is None:
            self.s.checked(self.s.transaction_commit, self.tx)
        self.reset()

    def rollback(self):
        try:
            if self.tx is not None:
                self.s.checked(self.s.transaction_rollback, self.tx)
        finally:
            self.reset()

    @staticmethod
    def duplicate(error):
        return isinstance(error, ValueError) and error.args == ("collision in immutable catalog keys",)

    def retry(self, error):
        self.rollback()
        return isinstance(error, RocksError) and str(error).startswith(("Operation timed out:", "Resource busy:"))

    def close(self):
        self.reset()
        self.s.readoptions_destroy(self.reads)
