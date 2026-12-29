"""The packet catcher: a process that only empties UDP sockets into memory.

adc_net.py starts it and hands it the sockets. It shares no interpreter lock with
the decrypting and reassembling, and takes up to 128 packets per system call.
Records sent back: socket id, address length, data length, address, data.
"""
import collections
import ctypes
import os
import select
import signal
import socket
import struct
import sys

COUNT, SIZE = 128, 2048
MAX_QUEUED = 64 << 20


class iovec(ctypes.Structure):
    _fields_ = [("base", ctypes.c_void_p), ("len", ctypes.c_size_t)]


class msghdr(ctypes.Structure):
    _fields_ = [("name", ctypes.c_void_p), ("namelen", ctypes.c_uint32), ("iov", ctypes.POINTER(iovec)),
                ("iovlen", ctypes.c_size_t), ("control", ctypes.c_void_p), ("controllen", ctypes.c_size_t),
                ("flags", ctypes.c_int)]


class mmsghdr(ctypes.Structure):
    _fields_ = [("hdr", msghdr), ("len", ctypes.c_uint)]


def main(fd):
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)  # we leave when the app closes its end
    chan = socket.socket(fileno=fd)
    chan.setblocking(False)
    recvmmsg = ctypes.CDLL(None, use_errno=True).recvmmsg
    data, names = ctypes.create_string_buffer(COUNT * SIZE), ctypes.create_string_buffer(COUNT * 28)
    dview, nview = memoryview(data).cast("B"), memoryview(names).cast("B")
    iovs, msgs = (iovec * COUNT)(), (mmsghdr * COUNT)()
    for i in range(COUNT):
        iovs[i].base, iovs[i].len = ctypes.addressof(data) + i * SIZE, SIZE
        msgs[i].hdr.name, msgs[i].hdr.namelen = ctypes.addressof(names) + i * 28, 28
        msgs[i].hdr.iov, msgs[i].hdr.iovlen = ctypes.pointer(iovs[i]), 1
    pack = struct.Struct("=IHH").pack
    socks, poll = {}, select.poll()  # fd -> id
    queue, queued, want_write = collections.deque(), 0, False
    poll.register(chan, select.POLLIN)
    while True:
        for ready, event in poll.poll():
            if ready == fd:
                if event & (select.POLLIN | select.POLLHUP | select.POLLERR):
                    try:
                        cmd, fds, _, _ = socket.recv_fds(chan, 5, 1)
                    except BlockingIOError:
                        cmd = None
                    if cmd == b"":
                        return  # the app is gone
                    if cmd:
                        op, ident = struct.unpack("=cI", cmd)
                        if op == b"+" and fds:
                            socks[fds[0]] = ident
                            poll.register(fds[0], select.POLLIN)
                        elif op == b"-":
                            for f in [f for f, i in socks.items() if i == ident]:
                                poll.unregister(f)
                                os.close(f)
                                del socks[f]
                continue
            ident = socks.get(ready)
            if ident is None:
                continue
            while True:
                n = recvmmsg(ready, msgs, COUNT, socket.MSG_DONTWAIT, None)
                if n <= 0:
                    break  # empty, or an ICMP error for one candidate
                out = []
                for i in range(n):
                    size, name = msgs[i].len, msgs[i].hdr.namelen
                    out += (pack(ident, name, size), nview[i * 28:i * 28 + name], dview[i * SIZE:i * SIZE + size])
                    msgs[i].hdr.namelen = 28
                if queued < MAX_QUEUED:
                    block = b"".join(out)
                    queue.append(block)
                    queued += len(block)
                if n < COUNT:
                    break
        while queue:
            try:
                sent = chan.send(queue[0])
            except BlockingIOError:
                break
            except OSError:
                return
            queued -= sent
            if sent == len(queue[0]):
                queue.popleft()
            else:
                queue[0] = memoryview(queue[0])[sent:]
        if bool(queue) != want_write:
            want_write = bool(queue)
            poll.modify(chan, select.POLLIN | (select.POLLOUT if want_write else 0))


main(int(sys.argv[1]))
