"""Collect camera packets the moment they arrive.

A 4 MP camera sends each full picture (keyframe) as one burst of several hundred
packets. asyncio reads one packet per turn of its loop, between decrypting and
reassembling the others, and Linux only holds a couple of hundred packets for a
socket by default. The rest of the burst was thrown away, so a keyframe never
arrived whole. A small separate process (adc_reader.py) does nothing but empty the
sockets into memory. If it can't run, a thread in this process does the same.
"""
import asyncio
import collections
import logging
import select
import os
import socket
import struct
import subprocess
import sys
import threading

from aioice import ice, turn

log = logging.getLogger("adc")
_live = set()
_dropped = 0


def _kernel_drops(sock):
    try:  # SO_MEMINFO, field 8: packets Linux dropped because the socket was full
        return int.from_bytes(sock.getsockopt(socket.SOL_SOCKET, 55, 36)[32:36], sys.byteorder)
    except OSError:
        return 0


def dropped():
    """Packets lost on this computer so far, over all sockets."""
    return _dropped + sum(_kernel_drops(s) for s in list(_live))


class _Catcher:
    """Our end of the packet-catching process."""

    def __init__(self):
        self.chan, theirs = socket.socketpair()
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "adc_reader.py")
        with theirs:
            self.proc = subprocess.Popen(
                [sys.executable, "-S", "-E", path, str(theirs.fileno())],
                pass_fds=[theirs.fileno()], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
        self.chan.setblocking(False)
        self.next, self.socks, self.rest, self.names = 0, {}, b"", {}
        self.loop = None

    def add(self, protocol, transport, wrapped):
        loop = asyncio.get_running_loop()
        if self.loop is None:
            self.loop = loop
            loop.add_reader(self.chan.fileno(), self.on_data)
        ident = self.next = self.next + 1
        socket.send_fds(self.chan, [struct.pack("=cI", b"+", ident)], [wrapped.fileno()])
        sock = wrapped.dup()  # kept for the drop counter
        self.socks[ident] = (protocol, transport, sock)
        _live.add(sock)
        protocol._adc_ident = ident

    def remove(self, ident):
        global _dropped
        entry = self.socks.pop(ident, None)
        if entry is None:
            return
        sock = entry[2]
        _live.discard(sock)
        _dropped += _kernel_drops(sock)
        sock.close()
        try:
            self.chan.send(struct.pack("=cI", b"-", ident))
        except OSError:
            pass

    def address(self, raw):
        if raw not in self.names:
            family, port = struct.unpack("=H", raw[:2])[0], struct.unpack("!H", raw[2:4])[0]
            host = raw[4:8] if family == socket.AF_INET else raw[8:24]
            self.names[raw] = (socket.inet_ntop(family, host), port)
        return self.names[raw]

    def on_data(self):
        try:
            got = self.chan.recv(1 << 18)
        except BlockingIOError:
            return
        except OSError:
            got = b""
        if not got:
            return self.lost()
        buf, at = self.rest + got, 0
        while len(buf) - at >= 8:
            ident, name, size = struct.unpack_from("=IHH", buf, at)
            end = at + 8 + name + size
            if end > len(buf):
                break
            entry = self.socks.get(ident)
            if entry and not entry[1].is_closing():
                split = at + 8 + name
                try:
                    entry[0].datagram_received(buf[split:end], self.address(buf[at + 8:split]))
                except Exception:
                    log.exception("packet handling failed")
            at = end
        self.rest = buf[at:]

    def lost(self):
        """The process died: carry on with threads."""
        global _catcher, _dropped
        _catcher = None
        self.loop.remove_reader(self.chan.fileno())
        self.chan.close()
        log.warning("packet reader stopped; using the built-in one")
        for protocol, transport, sock in self.socks.values():
            _live.discard(sock)
            sock.close()
            _read_in_thread(protocol, transport)
        self.socks.clear()


_catcher = None


def _take_over(protocol, transport):
    if transport.is_closing():
        return
    if _catcher is not None:
        wrapped = transport.get_extra_info("socket")
        _grow(wrapped)
        _catcher.add(protocol, transport, wrapped)
        asyncio.get_running_loop()._remove_reader(wrapped.fileno())
    else:
        _read_in_thread(protocol, transport)


SO_RCVBUFFORCE = 33  # like SO_RCVBUF, but may pass Linux's own limit (needs NET_ADMIN)


def _grow(sock):
    for option in (SO_RCVBUFFORCE, socket.SO_RCVBUF):  # the second is capped at Linux's limit
        try:
            sock.setsockopt(socket.SOL_SOCKET, option, 8 << 20)
            break
        except OSError:
            pass
    log.debug("packet buffer: %d KB", sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF) // 1024)


def _read_in_thread(protocol, transport):
    global _dropped
    if transport.is_closing():
        return
    loop, wrapped = asyncio.get_running_loop(), transport.get_extra_info("socket")
    sock = wrapped.dup()
    sock.setblocking(False)
    loop._remove_reader(wrapped.fileno())
    _grow(sock)
    queue, waiting = collections.deque(), threading.Event()
    _live.add(sock)

    def deliver():
        waiting.clear()
        for _ in range(len(queue)):
            data, addr = queue.popleft()
            if not transport.is_closing():
                protocol.datagram_received(data, addr)

    def read():
        global _dropped
        try:
            while not transport.is_closing() and not loop.is_closed():
                if not select.select([sock], [], [], 0.25)[0]:
                    continue
                while True:
                    try:
                        queue.append(sock.recvfrom(65536))
                    except (BlockingIOError, InterruptedError):
                        break
                    except OSError:
                        break  # an ICMP error for one candidate: carry on
                    if not waiting.is_set():
                        waiting.set()
                        loop.call_soon_threadsafe(deliver)
        except (RuntimeError, ValueError, OSError):
            pass  # the loop or the socket closed under us
        finally:
            _live.discard(sock)
            _dropped += _kernel_drops(sock)
            sock.close()

    threading.Thread(target=read, name="packets", daemon=True).start()


def install():
    global _catcher
    sys.setswitchinterval(0.001)
    if os.environ.get("ADC_READER") != "thread":
        try:
            _catcher = _Catcher()
        except Exception as err:
            log.warning("packet reader not started (%r); using the built-in one", err)
    for cls in (ice.StunProtocol, turn.TurnClientUdpProtocol):
        def patch(original):
            def connection_made(self, transport):
                original(self, transport)

                def start():
                    try:
                        _take_over(self, transport)
                    except Exception as err:  # keep asyncio's own reader
                        log.debug("fast packet reader not used: %r", err)

                # asyncio starts its own reader right after this call; replace it after that
                asyncio.get_running_loop().call_soon(start)
            return connection_made
        cls.connection_made = patch(cls.connection_made)

        def patch_lost(original):
            def connection_lost(self, exc):
                if _catcher is not None and hasattr(self, "_adc_ident"):
                    _catcher.remove(self._adc_ident)
                original(self, exc)
            return connection_lost
        cls.connection_lost = patch_lost(cls.connection_lost)
