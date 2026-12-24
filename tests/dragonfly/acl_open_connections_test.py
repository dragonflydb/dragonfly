"""
ACL changes and connections that are already open.

Each test is one cell: a kind of open connection (subscriber, pattern subscriber, shard
subscriber, a blocked BLPOP, a queued MULTI) and one change the
administrator makes to the user (a command removed, all commands removed, key rights narrowed,
channel rights cleared, the user set off, the user deleted).

Steps of a cell:
  1. the user opens the connection and a first delivery is seen (control);
  2. the administrator makes the change;
  3. a new connection of the same user is refused the same thing (control: the change is in
     force);
  4. the old connection is offered one more delivery.

CUT means the old connection must not be served any more. KEEPS means it still is, and that this
is the behavior Dragonfly has chosen or documents today (the reason is next to each such cell).
A KEEPS cell is there so that a change of that behavior is a decision and not an accident.
Everything is local and made up: users u1, u2, ..., keys payroll:N and queue:N, channels news:N.
"""

import re
import socket
import time

import pytest

from .instance import DflyInstance

PW = "pw-made-up-1"
PORT = [0]


class Err(str):
    pass


class Closed(Exception):
    pass


class Conn:
    def __init__(self):
        self.s = socket.create_connection(("127.0.0.1", PORT[0]), timeout=3)
        self.buf = b""

    def send(self, *a):
        a = [x if isinstance(x, bytes) else str(x).encode() for x in a]
        self.s.sendall(b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a))

    def _fill(self, deadline):
        left = deadline - time.time()
        if left <= 0:
            raise TimeoutError
        self.s.settimeout(left)
        try:
            d = self.s.recv(65536)
        except socket.timeout:
            raise TimeoutError
        except OSError:
            raise Closed
        if not d:
            raise Closed
        self.buf += d

    def _line(self, deadline):
        while b"\r\n" not in self.buf:
            self._fill(deadline)
        l, self.buf = self.buf.split(b"\r\n", 1)
        return l

    def _one(self, deadline):
        l = self._line(deadline)
        t, v = l[:1], l[1:]
        if t in b"+":
            return v.decode(errors="replace")
        if t == b"-":
            return Err(v.decode(errors="replace"))
        if t in b":":
            return int(v)
        if t in b"$=":
            n = int(v)
            if n < 0:
                return None
            while len(self.buf) < n + 2:
                self._fill(deadline)
            d, self.buf = self.buf[:n], self.buf[n + 2 :]
            return d.decode(errors="replace")
        if t in b"*~>":
            n = int(v)
            return None if n < 0 else [self._one(deadline) for _ in range(n)]
        if t == b"%":
            return [self._one(deadline) for _ in range(2 * int(v))]
        if t == b"_":
            return None
        return v.decode(errors="replace")  # , # ( and anything else: as text

    def read(self, timeout=2.0):
        """One reply, or None after the timeout. Raises Closed if the server closed it."""
        try:
            return self._one(time.time() + timeout)
        except TimeoutError:
            return None

    def cmd(self, *a, timeout=2.0):
        self.send(*a)
        return self.read(timeout)

    def is_open(self):
        """Read for a second; False as soon as the server has closed the connection."""
        end = time.time() + 1.0
        while time.time() < end:
            try:
                self.read(max(0.05, end - time.time()))
            except Closed:
                return False
        return True

    def saw(self, marker, timeout=1.5):
        """Read whatever arrives within the timeout; True if the marker is in any of it."""
        end = time.time() + timeout
        seen = False
        while time.time() < end:
            try:
                r = self.read(max(0.05, end - time.time()))
            except Closed:
                return seen
            if r is None:
                break
            if marker in repr(r):
                seen = True
                break
        return seen

    def close(self):
        try:
            self.s.close()
        except OSError:
            pass


def login(user, pw=PW):
    c = Conn()
    return c, c.cmd("AUTH", user, pw)


# Surfaces. open(c, n) opens it and returns the reply (Err if refused). offer(admin, n, marker)
# makes the server deliver. again(c, n) is what a new connection tries: it must be refused once
# the change is in force.
def flat(r):
    return repr(r)


class Surface:
    own = False  # own: the old connection itself asks (EXEC) instead of waiting for a delivery


class Subscribe(Surface):
    name = "Subscribe"
    cmdname = "subscribe"

    def open(self, c, n):
        return c.cmd("SUBSCRIBE", f"news:{n}")

    def offer(self, a, n, m):
        return a.cmd("PUBLISH", f"news:{n}", m)

    def again(self, c, n):
        return c.cmd("SUBSCRIBE", f"news:{n}")


class PSubscribe(Surface):
    name = "PSubscribe"
    cmdname = "psubscribe"

    def open(self, c, n):
        return c.cmd("PSUBSCRIBE", f"news:{n}*")

    def offer(self, a, n, m):
        return a.cmd("PUBLISH", f"news:{n}", m)

    def again(self, c, n):
        return c.cmd("PSUBSCRIBE", f"news:{n}*")


class ShardSubscribe(Surface):
    name = "ShardSubscribe"
    cmdname = "ssubscribe"

    def open(self, c, n):
        return c.cmd("SSUBSCRIBE", f"news:{n}")

    def offer(self, a, n, m):
        return a.cmd("SPUBLISH", f"news:{n}", m)

    def again(self, c, n):
        return c.cmd("SSUBSCRIBE", f"news:{n}")


class Blocking(Surface):
    name = "Blocking"
    cmdname = "blpop"

    def open(self, c, n):
        c.send("BLPOP", f"queue:{n}", "0")
        return "sent"

    def offer(self, a, n, m):
        return a.cmd("RPUSH", f"queue:{n}", m)

    def again(self, c, n):
        return c.cmd("BLPOP", f"queue:{n}", "1", timeout=2.5)


class Multi(Surface):
    name = "Multi"
    cmdname = "get"
    own = True

    def open(self, c, n):
        r = c.cmd("MULTI")
        return r if isinstance(r, Err) else c.cmd("GET", f"payroll:{n}")

    def again(self, c, n):
        return c.cmd("GET", f"payroll:{n}")


SURFACES = [Subscribe(), PSubscribe(), ShardSubscribe(), Blocking(), Multi()]
CHAN = ("Subscribe", "PSubscribe", "ShardSubscribe")
KEYS = ("Blocking", "Multi")
EVENTS = [  # name, the administrator's command for user U and surface S, the surfaces it applies to
    ("RemoveCmd", lambda u, s: ("ACL", "SETUSER", u, "-" + s.cmdname), None),
    ("RemoveAllCmds", lambda u, s: ("ACL", "SETUSER", u, "-@all"), None),
    ("RemoveKeys", lambda u, s: ("ACL", "SETUSER", u, "resetkeys", "~other:*"), KEYS),
    ("RemoveChans", lambda u, s: ("ACL", "SETUSER", u, "resetchannels"), CHAN),
    ("Disable", lambda u, s: ("ACL", "SETUSER", u, "off"), None),
    ("Delete", lambda u, s: ("ACL", "DELUSER", u), None),
]
counter = [0]


def blocked(admin):
    """Wait until the server reports a blocked client (the cells run one at a time)."""
    end = time.time() + 5
    while time.time() < end:
        m = re.search(r"blocked_clients:(\d+)", str(admin.cmd("INFO", "clients")))
        if m and int(m.group(1)) > 0:
            return True
        time.sleep(0.02)
    return False


def cell(s, ev, change):
    counter[0] += 1
    n = counter[0]
    u = f"u{n}"
    a = Conn()
    r = a.cmd("ACL", "SETUSER", u, "on", ">" + PW, "~*", "&*", "+@all")
    if isinstance(r, Err):
        return "control failed", f"cannot make the user: {r}"
    a.cmd("SET", f"payroll:{n}", "before")
    a.cmd("DEL", f"queue:{n}")
    c, r = login(u)
    if isinstance(r, Err):
        return "control failed", f"the user cannot sign in: {r}"
    try:
        # (1) open, and a first delivery
        r = s.open(c, n)
        if isinstance(r, Err):
            return "absent", f"cannot open: {r}"
        if s.own:
            r = c.cmd("EXEC")
            if "before" not in flat(r):
                return "control failed", f"EXEC before the change gave {flat(r)[:60]}"
            s.open(c, n)
        else:
            first = f"first-{n}"
            time.sleep(0.3)  # a server may register the surface a moment after its reply
            for _ in range(3):
                r = s.offer(a, n, first)
                if isinstance(r, Err):
                    return "control failed", f"the first delivery was refused: {r}"
                ok = c.saw(first, 1.0)
                if ok:
                    break
            if not ok:
                return "control failed", "nothing delivered before the change"
            time.sleep(0.3)
            while c.read(0.2) is not None:  # drop the repeats of the first delivery
                pass
            if s.name == "Blocking":
                s.open(c, n)
                if not blocked(a):
                    return "control failed", "the server does not list the BLPOP as blocked"
        time.sleep(0.2)
        # (2) the change
        r = a.cmd(*change(u, s))
        if isinstance(r, Err):
            return "absent", f"the server refuses the change: {r}"
        time.sleep(0.3)
        # (3) is it in force for a new connection?
        c2, r2 = login(u)
        if isinstance(r2, Err):
            inforce = True
            how = f"new sign-in refused ({r2[:40]})"
        else:
            try:
                r3 = s.again(c2, n)
            except Closed:
                r3 = Err("connection closed")
            inforce = isinstance(r3, Err)
            how = f"new connection: {flat(r3)[:50]}"
        c2.close()
        if not inforce:
            return "not in force", how
        # (4) one more delivery to the old connection
        if s.own:
            try:
                r = c.cmd("EXEC")
            except Closed:
                return "cut", f"{how}; the old connection was closed"
            if "before" in flat(r):
                return "served", f"{how}; EXEC on the old connection: {flat(r)[:50]}"
            if ev == "Delete" and c.is_open():
                return "open", f"{how}; EXEC gave {flat(r)[:50]}, but the connection is not closed"
            return "cut", f"{how}; EXEC on the old connection: {flat(r)[:50]}"
        marker = f"secret-{n}"
        r = s.offer(a, n, marker)
        if isinstance(r, Err):
            return "control failed", f"the last delivery was refused: {r}"
        if c.saw(marker):
            return "served", f"{how}; the old connection received it"
        if c.is_open():
            return "open", f"{how}; the old connection received nothing, but it is not closed"
        return "cut", f"{how}; the old connection was closed"
    except Closed:
        return "control failed", "the connection closed before the change"
    finally:
        c.close()
        a.cmd("ACL", "DELUSER", u)
        a.cmd("DEL", f"queue:{n}", f"payroll:{n}")
        a.close()


CUT, KEEPS = "cut", "keeps"
OWN_TEST = "test_acl_revoke_pub_sub_while_subscribed: a subscriber keeps receiving after -SUBSCRIBE"
OFF = "a user set off keeps the connections it authenticated before (the Redis ACL semantics)"
BLOCKED = "a command that was already blocked completes"
EXEC = "an ACL change is eventually consistent, a running MULTI/EXEC may finish (#6340)"

# surface, event, expectation, reason (for KEEPS)
# Multi: EXEC runs a GET queued before -get, but EXEC itself is refused after -@all.
CELLS = [
    ("Subscribe", "RemoveCmd", KEEPS, OWN_TEST),
    ("Subscribe", "RemoveAllCmds", KEEPS, OWN_TEST),
    ("Subscribe", "RemoveChans", CUT, ""),
    ("Subscribe", "Disable", KEEPS, OFF),
    ("Subscribe", "Delete", CUT, ""),
    ("PSubscribe", "RemoveCmd", KEEPS, OWN_TEST),
    ("PSubscribe", "RemoveAllCmds", KEEPS, OWN_TEST),
    ("PSubscribe", "RemoveChans", CUT, ""),
    ("PSubscribe", "Disable", KEEPS, OFF),
    ("PSubscribe", "Delete", CUT, ""),
    ("ShardSubscribe", "RemoveCmd", KEEPS, OWN_TEST),
    ("ShardSubscribe", "RemoveAllCmds", KEEPS, OWN_TEST),
    ("ShardSubscribe", "RemoveChans", CUT, ""),
    ("ShardSubscribe", "Disable", KEEPS, OFF),
    ("ShardSubscribe", "Delete", CUT, ""),
    ("Blocking", "RemoveCmd", KEEPS, BLOCKED),
    ("Blocking", "RemoveAllCmds", KEEPS, BLOCKED),
    ("Blocking", "RemoveKeys", KEEPS, BLOCKED),
    ("Blocking", "Disable", KEEPS, OFF),
    ("Blocking", "Delete", CUT, ""),
    ("Multi", "RemoveCmd", KEEPS, EXEC),
    ("Multi", "RemoveAllCmds", CUT, ""),
    ("Multi", "RemoveKeys", KEEPS, EXEC),
    ("Multi", "Disable", KEEPS, OFF),
    ("Multi", "Delete", CUT, ""),
]


class TestOpenConnectionAfterAclChange:
    @pytest.mark.parametrize(
        "surface,event,expect,why", CELLS, ids=[f"{c[0]}-{c[1]}" for c in CELLS]
    )
    def test_cell(self, df_server: DflyInstance, surface, event, expect, why):
        PORT[0] = df_server.port
        s = next(x for x in SURFACES if x.name == surface)
        change = next(c for name, c, _ in EVENTS if name == event)
        verdict, detail = cell(s, event, change)
        # "cut": the server closed the old connection, or refused its EXEC. "served": it still got
        # the delivery. Anything else is a failed control, or a connection that stays open.
        assert verdict in ("cut", "served"), f"{verdict}: {detail}"
        if expect == CUT:
            assert verdict == "cut", detail
        else:
            assert verdict == "served", f"expected today's behavior ({why}); {detail}"
