"""
Session manager: one camera session per camera, shared by every viewer.

go2rtc runs adc_client.py for each viewer (a dashboard, the Home app, a
snapshot). The client connects to this manager over a local socket. The
manager starts the camera's session (adc_stream.py) on the first viewer, sends
each new viewer the latest keyframe straight away, fans the live video out to
everyone, and keeps the session open for `linger` seconds after the last
viewer leaves, so the Home app's snapshot every ~10s reuses one warm session
instead of opening a new one each time.
"""

import asyncio
import logging
import os
import signal
import struct

log = logging.getLogger("bridge")

MAX_GOP_BYTES = 8 * 1024 * 1024       # cap on the cached keyframe + following frames
NO_PICTURE_LINGER = 180               # keep trying this long after viewers give up on a camera that's still waking
MAX_CLIENT_BUFFER = 8 * 1024 * 1024   # drop a viewer that falls this far behind


def has_idr(au):
    """True if an Annex-B access unit contains an IDR slice (NAL type 5)."""
    i = 0
    while True:
        i = au.find(b"\x00\x00\x01", i)
        if i < 0 or i + 3 >= len(au):
            return False
        if au[i + 3] & 0x1F == 5:
            return True
        i += 3


def stream_header(au):
    """The SPS and PPS at the start of a keyframe (what a player needs to know
    about the video), padded so go2rtc can tell what it is getting. No picture."""
    nals = []
    for part in au[:4096].split(b"\x00\x00\x01")[1:]:
        nal = part.rstrip(b"\x00")
        if not nal or nal[0] & 0x1F not in (7, 8, 9):
            break
        if nal[0] & 0x1F != 9:
            nals.append(b"\x00\x00\x00\x01" + nal)
    if [n[4] & 0x1F for n in nals[:2]] != [7, 8]:
        return None
    return b"".join(nals) + b"\x00\x00\x00\x01\x0c" + b"\xff" * 300 + b"\x80"


class Spare:
    """One camera process that is already loaded. Loading takes a Raspberry Pi
    about two seconds, and players only wait about five for a first picture."""

    def __init__(self):
        self.proc = self.task = None

    def take(self):
        proc, self.proc = self.proc, None
        return proc if proc is not None and proc.returncode is None else None

    def refill(self, app_dir, env, delay=0):
        if self.task is None or self.task.done():
            self.task = asyncio.create_task(self._refill(app_dir, env, delay))

    async def _refill(self, app_dir, env, delay):
        await asyncio.sleep(delay)
        if self.proc is None or self.proc.returncode is not None:
            self.proc = await spawn(app_dir, "--wait", env, stdin=asyncio.subprocess.PIPE)

    def close(self):
        if self.task is not None:
            self.task.cancel()
        proc = self.take()
        if proc is not None:
            proc.stdin.close()  # it leaves when told nothing


async def spawn(app_dir, arg, env, stdin=None):
    return await asyncio.create_subprocess_exec(
        "python3", "-u", os.path.join(app_dir, "adc_stream.py"), arg,
        stdin=stdin, stdout=asyncio.subprocess.PIPE, env=env,
    )


def stream_env(debug):
    env = dict(os.environ, ADC_FRAMED="1")
    if debug:
        env["ADC_DEBUG"] = "1"
    return env


SPARE = Spare()


class Camera:
    def __init__(self, name, entity, app_dir, linger, debug, always_on=False):
        self.name = name
        self.entity = entity
        self.app_dir = app_dir
        self.linger = linger
        self.debug = debug
        self.always_on = always_on
        self.clients = set()
        self.gop = []
        self.gop_bytes = 0
        self.header = self._load_header()  # stream_header() of the newest keyframe, kept between sessions
        self.waiting = set()  # viewers that have not been sent a keyframe yet
        self.proc = None
        self.pump_task = None
        self.linger_task = None
        self.stopping = False
        self.start_lock = asyncio.Lock()

    # -- the video's description, for viewers that arrive before a picture --

    def _header_file(self):
        return os.path.join(os.environ.get("ADC_DATA_DIR", "/data"), f"header_{self.name}.h264")

    def _load_header(self):
        try:
            with open(self._header_file(), "rb") as f:
                return f.read(8192) or None
        except OSError:
            return None

    def _learn_header(self, au):
        header = stream_header(au)
        if header and header != self.header:
            self.header = header
            try:
                with open(self._header_file(), "wb") as f:
                    f.write(header)
            except OSError:
                pass

    async def _reassure(self, writer):
        """Players hang up after about 5 silent seconds. Until there is a picture,
        repeat the description every second so they keep waiting (for up to 40s)."""
        for _ in range(40):
            if writer not in self.waiting:
                return
            if self.header:
                writer.write(self.header)
            await asyncio.sleep(1)

    # -- viewers ---------------------------------------------------------

    async def handle_client(self, reader, writer):
        self._cancel_linger()
        async with self.start_lock:
            if self.proc is None:
                await self._start()
        # Send the cached keyframe + frames, then join the live fan-out. No
        # await in between, so no live frame can slip in ahead of the cache.
        for au in self.gop:
            writer.write(au)
        if not self.gop:
            self.waiting.add(writer)
        self.clients.add(writer)
        reassure = asyncio.create_task(self._reassure(writer))
        log.debug("%s: viewer joined (%d watching)", self.name, len(self.clients))
        try:
            await writer.drain()
            while await reader.read(4096):
                pass  # clients never send anything; EOF means they left
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            reassure.cancel()
            self._drop(writer)

    def _drop(self, writer):
        if writer in self.clients:
            self.clients.discard(writer)
            self.waiting.discard(writer)
            log.debug("%s: viewer left (%d watching)", self.name, len(self.clients))
        try:
            writer.close()
        except Exception:
            pass
        if not self.clients and self.proc is not None and self.linger_task is None and not self.always_on:
            self.linger_task = asyncio.create_task(self._linger_then_stop())

    def _cancel_linger(self):
        if self.linger_task is not None:
            self.linger_task.cancel()
            self.linger_task = None

    async def _linger_then_stop(self):
        waited = self.linger
        try:
            await asyncio.sleep(self.linger)
            if self.linger and not self.gop and self.linger < NO_PICTURE_LINGER:
                # No picture yet: keep waking the camera so the next viewer gets one.
                waited = NO_PICTURE_LINGER
                deadline = asyncio.get_running_loop().time() + NO_PICTURE_LINGER - self.linger
                while not self.gop and asyncio.get_running_loop().time() < deadline:
                    await asyncio.sleep(1)
                if self.gop:
                    waited += self.linger
                    await asyncio.sleep(self.linger)
        except asyncio.CancelledError:
            return
        self.linger_task = None
        if not self.clients:
            log.info("%s: no viewers for up to %ds, closing camera session", self.name, waited)
            await self.stop()

    def request_keyframe(self):
        """Ask the running session for a fresh keyframe, for a viewer that joined
        go2rtc mid-stream. Only once video is flowing: by then the session has
        its SIGUSR1 handler in place (the default action would end the process)."""
        proc = self.proc
        if proc is None or proc.returncode is not None or not self.gop:
            return False
        try:
            proc.send_signal(signal.SIGUSR1)
        except ProcessLookupError:
            return False
        log.debug("%s: viewer joined mid-stream; asked the camera for a keyframe", self.name)
        return True

    # -- camera session process ------------------------------------------

    async def start_always_on(self):
        async with self.start_lock:
            if self.proc is None:
                await self._start()

    async def _start(self):
        env = stream_env(self.debug)
        self.gop, self.gop_bytes = [], 0
        proc = SPARE.take()
        if proc is not None:
            try:
                proc.stdin.write(self.entity.encode() + b"\n")
                await proc.stdin.drain()
            except (ConnectionError, RuntimeError):
                proc = None
        self.proc = proc or await spawn(self.app_dir, self.entity, env)
        SPARE.refill(self.app_dir, env, 4)
        self.pump_task = asyncio.create_task(self._pump(self.proc))

    async def _pump(self, proc):
        try:
            while True:
                header = await proc.stdout.readexactly(4)
                au = await proc.stdout.readexactly(struct.unpack(">I", header)[0])
                key = has_idr(au)
                if key:
                    self.gop, self.gop_bytes = [au], len(au)
                    self._learn_header(au)
                    self.waiting.clear()
                elif self.gop:
                    self.gop.append(au)
                    self.gop_bytes += len(au)
                    if self.gop_bytes > MAX_GOP_BYTES:
                        self.gop, self.gop_bytes = [], 0
                for w in list(self.clients):
                    if w in self.waiting:
                        continue  # nothing can be shown before a keyframe
                    if w.transport.get_write_buffer_size() > MAX_CLIENT_BUFFER:
                        log.warning("%s: a viewer fell too far behind; disconnecting it", self.name)
                        self._drop(w)
                    else:
                        w.write(au)
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        await proc.wait()
        if proc is not self.proc:
            return
        self.proc = None
        self.gop, self.gop_bytes = [], 0
        if (self.clients or self.always_on) and not self.stopping:
            log.warning("%s: camera session process exited (code %s); restarting", self.name, proc.returncode)
            await asyncio.sleep(2)
            if (self.clients or self.always_on) and self.proc is None and not self.stopping:
                await self._start()
        elif self.clients:
            for w in list(self.clients):
                self._drop(w)

    async def stop(self):
        proc, self.proc = self.proc, None
        self._cancel_linger()
        if proc is None or proc.returncode is not None:
            return
        self.stopping = True
        try:
            proc.send_signal(signal.SIGTERM)
            try:
                await asyncio.wait_for(proc.wait(), timeout=6)
            except asyncio.TimeoutError:
                proc.kill()
                await proc.wait()
        finally:
            self.stopping = False
            self.gop, self.gop_bytes = [], 0


async def serve(cameras, sock_dir):
    """Start one unix socket per camera. Returns the servers."""
    os.makedirs(sock_dir, exist_ok=True)
    servers = []
    for cam in cameras:
        path = os.path.join(sock_dir, f"{cam.name}.sock")
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        servers.append(await asyncio.start_unix_server(cam.handle_client, path=path))
    return servers
