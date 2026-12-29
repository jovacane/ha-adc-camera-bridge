"""Collect camera packets the moment they arrive.

A 4 MP camera sends each full picture (keyframe) as one burst of several hundred
packets. asyncio reads one packet per turn of its loop, between decrypting and
reassembling the others, and Linux only holds a couple of hundred packets for a
socket by default. The rest of the burst was thrown away, so a keyframe never
arrived whole. Here a small thread does nothing but empty the socket into memory.
"""
import asyncio
import collections
import logging
import select
import socket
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


def _take_over(protocol, transport):
    global _dropped
    if transport.is_closing():
        return
    loop, wrapped = asyncio.get_running_loop(), transport.get_extra_info("socket")
    sock = wrapped.dup()
    sock.setblocking(False)
    loop._remove_reader(wrapped.fileno())
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 << 20)  # Linux caps this at its own limit
    except OSError:
        pass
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
    sys.setswitchinterval(0.001)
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
