"""Partition test clients or discard one reply from their private MySQL connection."""
import selectors
import socket
import socketserver
import threading


class Forwarder(socketserver.BaseRequestHandler):
    def handle(self):
        gate = self.server
        upstream = None
        try:
            with gate.lock:
                if not gate.online:
                    return
                upstream = socket.create_connection(gate.target, timeout=2)
                # Forward small transaction replies immediately when testing a lost COMMIT acknowledgement.
                self.request.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                upstream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                gate.sockets.update((upstream, self.request))
            with selectors.DefaultSelector() as poll:
                poll.register(self.request, selectors.EVENT_READ, upstream)
                poll.register(upstream, selectors.EVENT_READ, self.request)
                while True:
                    for event, _ in poll.select():
                        data = event.fileobj.recv(65536)
                        if not data:
                            return
                        if event.fileobj is upstream and gate.drop_reply.is_set():
                            gate.drop_reply.clear()
                            gate.dropped.set()
                            return
                        event.data.sendall(data)
        except OSError:
            pass
        finally:
            with gate.lock:
                gate.sockets.difference_update((upstream, self.request))
            if upstream:
                upstream.close()


class MysqlGate(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, env):
        super().__init__(("127.0.0.1", 0), Forwarder)
        self.target = env.get("KYTE_MYSQL_HOST", "127.0.0.1"), int(env.get("KYTE_MYSQL_PORT", "3306"))
        self.lock = threading.Lock()
        self.sockets = set()
        self.drop_reply = threading.Event()
        self.dropped = threading.Event()
        self.online = False
        self.thread = threading.Thread(target=self.serve_forever, kwargs={"poll_interval": 0.05})
        self.thread.start()

    def set_online(self, online):
        with self.lock:
            self.online = online
            if not online:
                for conn in self.sockets:
                    try:
                        conn.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass

    def __exit__(self, *args):
        self.set_online(False)
        self.shutdown()
        self.thread.join()
        return super().__exit__(*args)
