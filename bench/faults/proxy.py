"""A TCP proxy the nemesis can cut: the harness's in-process stand-in for Toxiproxy, for CI and a laptop.

    proxy = CutProxy(56204, ("127.0.0.1", 56202))   # the API's RECEIPTDB_DSN names 127.0.0.1:56204

- `cut()` resets every connection through it at once (SO_LINGER 0, so each side sees a reset, not a clean close): a
  network blip, a load balancer dropping its flows, PgBouncer's client side vanishing.
- `arm(pattern)` is the wire-triggered cut, the deterministic fault: the next client-to-server message containing
  `pattern` is forwarded, then that one connection is reset, so the statement reached the database and its reply can't
  reach the API. Postgres's protocol carries statement text in the clear, so `arm(b"COMMIT")` needs no parsing. One
  shot: it disarms as it fires, and `fired` is set. A pattern split across two reads of the socket would be missed;
  statements the product sends are far shorter than a read (64 KB), and a case that expects its cut checks `fired`.
  A statement psycopg has prepared (after `prepare_threshold` executions, in session mode where the pool prepares)
  goes as an Execute of a named statement, without its text, so no pattern sees it: the cases here run each statement
  once on a fresh server, and piece 7's cases for every lifecycle operation must arm on statements not yet prepared
  (or turn preparing off for the case).
- `partition(on)` stops forwarding without closing anything: both sides wait, as across a partition, until a timeout
  or keepalive gives up. `latency(seconds)` delays every chunk each way.
- `repoint(upstream, cut=True)` moves it (the failover pair's VIP, `pair.py`): new connections go to `upstream`, live
  ones reset (or, `cut=False`, left on the old node).
- `heal()` undoes all of them (a cut has nothing to undo: new connections are accepted throughout, so the pool
  reconnects as it would after a blip).

On the server pair the nemesis drives Toxiproxy's HTTP API with the same calls instead (piece 8b; the design's "The
faults")."""

from __future__ import annotations

import os
import socket
import struct
import threading
import time


class CutProxy:
    def __init__(self, listen_port: int, upstream: tuple[str, int], host: str = "127.0.0.1"):
        self.upstream = upstream
        self.server = socket.create_server((host, listen_port))  # no reuse_port: a port in use fails here, loudly
        self.lock = threading.Lock()
        self.live: set[socket.socket] = set()
        self._severed: set[socket.socket] = set()  # clients whose armed cut fired: relay nothing back (_fire)
        self.partitioned = threading.Event()
        self.delay = 0.0
        self.cuts = 0          # cut() calls and wire-triggered cuts
        self.accepted = 0      # client connections accepted
        self._trigger: bytes | None = None
        self._route = 0        # bumped by a cutting repoint: a connection made to the route before it is reset
        self.fired = threading.Event()
        self._closed = False
        self._accepter = threading.Thread(target=self._accept, daemon=True, name="proxy-accept")
        self._accepter.start()

    @property
    def port(self) -> int:
        return self.server.getsockname()[1]

    def _accept(self) -> None:
        while True:
            try:
                client, _ = self.server.accept()
            except OSError:
                return
            with self.lock:
                target, route = self.upstream, self._route
            try:
                up = socket.create_connection(target, timeout=5)
                up.settimeout(None)
            except OSError:
                client.close()
                continue
            with self.lock:
                stale = route != self._route   # a cutting repoint ran while this one connected to the old node
                if not stale:
                    self.live |= {client, up}
                    self.accepted += 1
            if stale:
                with self.lock:
                    for s in (client, up):
                        self._kill(s, reset=True)
                        s.close()               # no pump ever saw it: its number can go now
                continue
            pumps = [2]                         # the pair's pumps still running (_release)
            for a, b, upstream in ((client, up, True), (up, client, False)):
                threading.Thread(target=self._pump, args=(a, b, upstream, pumps), daemon=True,
                                 name="proxy-pump").start()

    def _take_trigger(self, data: bytes) -> bool:
        """Whether this client message fires the armed cut; at most one message ever does."""
        if self._trigger is None or self._trigger not in data:
            return False
        with self.lock:
            if self._trigger is None or self._trigger not in data:
                return False
            self._trigger = None
            return True

    def _pump(self, src: socket.socket, dst: socket.socket, upstream: bool, pumps: list[int]) -> None:
        try:
            while True:
                data = src.recv(65536)
                if not data:
                    break
                while self.partitioned.is_set():
                    time.sleep(0.01)
                if self.delay:
                    time.sleep(self.delay)
                if not upstream and dst in self._severed:
                    break                       # an armed cut fired on this connection: no reply gets through
                if upstream and self._take_trigger(data):
                    self._fire(src, dst, data)
                    return
                dst.sendall(data)
        except OSError:
            pass
        finally:
            self._drop(src)
            self._drop(dst)
            self._release(src, dst, pumps)

    def _fire(self, client: socket.socket, up: socket.socket, data: bytes) -> None:
        """The armed cut: forward `data`, then reset both sides, with no byte of the reply reaching the client.

        Both happen in an order the other threads can't race. The client is marked severed and both sockets are taken
        out of `live` (so this thread owns their close) before the message goes on: the server's reply can only exist
        after the forward, so the server-to-client pump meets the mark before it could relay any of it, and its
        `finally` finds the sockets already owned and leaves them alone. Forwarding first and marking after let the
        reply race through (the armed-cut test, 3 in 200 runs on Linux): the API saw its COMMIT succeed where the case
        expects an unknown outcome."""
        with self.lock:
            self._severed.add(client)           # kept until close(): a reply arriving late still meets it
            owned = [s for s in (client, up) if s in self.live]   # a concurrent cut() may own them already
            self.live.difference_update(owned)
        try:
            up.sendall(data)                    # the message reaches the server; its reply won't reach the client
            # `fired` before the resets: the API answers its caller as soon as its connection resets, so a case that
            # reads `fired` right after that answer must already see it set.
            with self.lock:
                self.cuts += 1
            self.fired.set()
        finally:
            with self.lock:
                for s in owned:
                    self._kill(s, reset=True)

    def _drop(self, s: socket.socket, reset: bool = False) -> None:
        """End `s` if no other thread owns its end: only the call that takes it out of `live` ends it. Without
        that, a cut's reset lost the race about half the time (681 clean closes in 1200 cuts on macOS): the cut closed
        one socket, the pump that woke ran its `finally` and closed the other without linger, a FIN, before the cut
        reached it."""
        with self.lock:
            if s not in self.live:
                return                          # a cut, an armed cut or the other pump owns its end
            self.live.discard(s)
            self._kill(s, reset)

    def _kill(self, s: socket.socket, reset: bool) -> None:
        """End `s`'s connection now (with a reset: SO_LINGER 0) and keep its descriptor number taken. Called with
        the lock held.

        The connection ends as a close ends it, but the number isn't freed: a fresh, unconnected socket is `dup2`ed
        over it, which closes the connection (its last descriptor) and leaves the number occupied until the pair's
        pumps have both returned (`_release`). A plain `close()` here freed the number under a pump still using it.
        CPython's `recv` reads the socket's number after it has released the GIL, so a pump preempted between that
        read and the system call ran its `recv` on whichever new socket had been given the number meanwhile (the
        kernel hands out the lowest free one, so the next connection's): it took that connection's bytes and dropped
        them, and the client waited out its timeout with no echo (`test_every_cut_is_a_reset` in CI, once; with a
        1 ms delay planted in that window on a third of the calls, 193 connections in 20,000 on Linux, then none).
        On the dead socket the late `recv` gets ENOTCONN.

        On Linux, ending a socket from another thread neither wakes a `recv` blocked on it nor releases it, so
        nothing reaches the wire and the pump stays parked: a cut would be a silent partition there (macOS wakes the
        `recv`). `shutdown(SHUT_RD)` wakes it on both and sends nothing (SHUT_RDWR would send a FIN before the
        reset), and the connection's last user, the waking pump if it was in `recv`, sends the reset."""
        if s.fileno() < 0:
            return
        try:
            if reset:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            s.shutdown(socket.SHUT_RD if reset else socket.SHUT_RDWR)
        except OSError:
            pass  # not connected (the peer went first)
        try:
            with socket.socket(s.family, s.type) as dead:
                os.dup2(dead.fileno(), s.fileno(), inheritable=False)
        except OSError:
            pass  # no descriptor to spare: the connection ends when its pumps return (_release)

    def _release(self, a: socket.socket, b: socket.socket, pumps: list[int]) -> None:
        """A pump has returned: when the pair's other one has too, no thread can use either socket again, and their
        descriptor numbers are freed. Under the lock, so no `_kill` is working on a number as it goes."""
        with self.lock:
            pumps[0] -= 1
            if pumps[0]:
                return
            for s in (a, b):
                if s in self.live:              # can't be: each pump drops both before it releases
                    self.live.discard(s)
                    self._kill(s, reset=False)
                s.close()

    def cut(self) -> int:
        """Reset every connection through the proxy now; return how many sockets were cut. It takes them all out of
        `live` first, so it owns every close and each one is a reset, never a pump's clean close."""
        with self.lock:
            victims = list(self.live)
            self.live.clear()
            self.cuts += 1
            for s in victims:
                self._kill(s, reset=True)
        return len(victims)

    def arm(self, pattern: bytes) -> None:
        """Cut the connection that next sends a message containing `pattern`, right after forwarding it."""
        if not pattern:
            raise ValueError("an empty pattern would fire on the first message")
        with self.lock:
            self.fired.clear()
            self._trigger = pattern

    def disarm(self) -> None:
        with self.lock:
            self._trigger = None

    @property
    def armed(self) -> bool:
        return self._trigger is not None

    def partition(self, on: bool) -> None:
        (self.partitioned.set if on else self.partitioned.clear)()

    def latency(self, seconds: float) -> None:
        self.delay = max(0.0, seconds)

    def repoint(self, upstream: tuple[str, int], cut: bool = True) -> int:
        """The VIP moved (the failover pair, `pair.py`): new connections go to `upstream`, and with `cut` every live one
        is reset now, as a moved address leaves the old flows dead (without, they stay on the old node: a stale route).
        Returns how many sockets were cut. A connection being made to the old node as this runs (its accept read the
        old route) is reset when it would register, so a cutting repoint leaves nothing on the old node."""
        with self.lock:
            self.upstream = upstream
            if cut:
                self._route += 1
        return self.cut() if cut else 0

    def heal(self) -> None:
        self.disarm()
        self.partition(False)
        self.latency(0.0)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self.heal()
        # Shut the listener down before closing it: on Linux, close() alone doesn't wake the thread blocked in
        # accept(), whose call keeps the socket open and listening, so the port stays bound (the next case's proxy on
        # it fails with EADDRINUSE) and new connections still queue on it. shutdown() wakes accept() everywhere.
        try:
            self.server.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass                                # macOS: ENOTCONN on a listener; close() wakes accept() there
        self.server.close()
        self._accepter.join(5)
        self.cut()
        with self.lock:
            self._severed.clear()

    def __enter__(self) -> CutProxy:
        return self

    def __exit__(self, *exc) -> None:
        self.close()
