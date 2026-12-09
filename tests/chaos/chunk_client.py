"""Shared C client fixture for real ChunkServer repair and target-binding checks."""
import ctypes as c


class ClientOptions(c.Structure):
    _fields_ = [("size", c.c_uint32), ("abi", c.c_uint32), ("host", c.c_char_p),
                ("port", c.c_uint16), ("reserved", c.c_uint16), ("requests", c.c_uint32),
                ("timeout", c.c_uint64), ("bytes", c.c_uint64)]


def open_client(library, port):
    lib = c.CDLL(str(library))
    options = ClientOptions()
    lib.kytestore_client_options_init(c.byref(options))
    options.port = port
    client = c.c_void_p()
    error = c.create_string_buffer(256)
    if lib.kytestore_client_open(c.byref(options), c.byref(client), error):
        raise RuntimeError(error.value)
    args = [c.c_void_p, c.c_uint64, c.c_uint64, c.c_void_p, c.c_uint64]
    lib.kytestore_chunk_append.argtypes = [c.c_void_p,c.c_uint64,c.c_uint64,c.c_uint64,c.c_void_p,c.c_uint64,c.c_void_p]
    lib.kytestore_chunk_read_into.argtypes = [*args, c.POINTER(c.c_uint64), c.c_void_p]
    lib.kytestore_client_close.argtypes = [c.c_void_p]
    return lib, client
