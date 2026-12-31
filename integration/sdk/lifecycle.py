"""The route store's life around the built gateway: provision, start, change, stop, restart, kill, and every refusal to start.

`run` calls this after cases.py, on the artifact that it built. Alone, against an artifact of this checkout's HEAD:

  integration/sdk/lifecycle.py --out ARTIFACT --artifact-sha256 HEX64 --work NEW_PRIVATE_DIR

It runs on the host and uses the real scripts/telelem, scripts/route-store/{provision,boot-artifact} and docker. It prints JSON
lines in the form of cases.py, the last one a summary, and removes nothing below --work.

The gateway is one process: the lock wrapper becomes the VM, which is the container's PID 1 and holds the lock until it ends. What
is checked of it is read from the kernel (/proc) on the host, so this needs Linux with a local docker daemon.

A container is stopped or killed only by its full ID, and only after `writer` has tied that ID to this run's name, image and store
and to the process that holds the store's lock. The one process signalled directly is the docker client that this script started.
"""
import argparse
import hashlib
import json
import os
import re
import shutil
import signal
import ssl
import subprocess
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve()
ROOT = HERE.parents[2] if len(HERE.parents) > 2 else None  # in the container the file is /lifecycle.py
T = 120  # seconds for one container to start, answer or end
ROUTE = ["--tenant", "local", "--route", "chat"]
CARD = ["--deployments", "a,b", "--preferred", "a", "--fallback-on-refusal", "true", "--deadline-ms", "5000", "--max-attempts", "2"]
ROLES = {"bootstrap": "bootstrap.json", "fixture_ca": "fixture-ca.pem", "downstream_cert": "downstream-cert.pem",
         "downstream_key": "downstream-key.pem"}
SYSCTLS = {"tcp_slow_start_after_idle": "0", "tcp_rmem": "4096 131072 6291456"}  # of the container's network, under net.ipv4
BUSY = "with-route-store-lock: busy: another writer holds the lock on /sbx/store; command not run\n"
BIND = "bind-recursive=disabled,bind-propagation=private"

failed, total = [], 0


def say(**line):
    print(json.dumps(line, default=str), flush=True)


def check(name, want, got):
    global total
    total += 1
    if want != got:
        failed.append(name)
    say(check=name, case="lifecycle", ok=want == got, **({"got": got} if want == got else {"want": want, "got": got}))


def events(text):
    """The JSON objects of a whole output, one per line. Anything else in it stays in the list as text, so that no check misses it."""
    lines = text.split("\n")
    return [event(x) for x in (lines if lines[-1] else lines[:-1])]


def event(line):
    try:
        return json.loads(line) if line.startswith("{") else line
    except ValueError:
        return line


def kinds(out):
    return [x.get("event") if isinstance(x, dict) else x for x in out]


def sha(data):
    return hashlib.sha256(data).hexdigest()


def snapshot(store):
    """Names, inodes, sizes, times, modes and content: any write or replacement shows."""
    out = []
    for p in sorted(store.rglob("*")):
        s = p.lstat()
        out.append([str(p.relative_to(store)), s.st_ino, s.st_size, s.st_mtime_ns, oct(s.st_mode), sha(p.read_bytes()) if p.is_file() else None])
    return out


# ── the kernel's view of a store ──────────────────────────────────────────────────────────

def fds_on(pid, store):
    want, got = store.stat(), []
    try:
        names = os.listdir(f"/proc/{pid}/fd")
    except OSError:
        return []
    for fd in names:
        try:
            s = os.stat(f"/proc/{pid}/fd/{fd}")
        except OSError:
            continue
        if (s.st_dev, s.st_ino) == (want.st_dev, want.st_ino):
            got.append(int(fd))
    return got


def holders(store):
    """Every process that this user can look into and that has the store open."""
    return sorted(int(p) for p in os.listdir("/proc") if p.isdigit() and fds_on(p, store))


def locked(pid, fd, store):
    s = store.stat()
    key = f"{os.major(s.st_dev):02x}:{os.minor(s.st_dev):02x}:{s.st_ino}"
    return bool(re.search(rf"^lock:.*FLOCK +ADVISORY +WRITE .* {key} ", Path(f"/proc/{pid}/fdinfo/{fd}").read_text(), re.M))


def started(pid):
    return Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[19]


class Life:
    def __init__(self, a):
        self.out, self.asha, self.work = a.out.resolve(), a.artifact_sha256, a.work.resolve()
        lines = dict(x.split(" ", 1) for x in (self.out / "PROVENANCE").read_text().splitlines()[:2])
        self.commit, self.image = lines["commit"], lines["image"]
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("OPENAI_", "ANTHROPIC_", "AZURE_OPENAI", "TELELEM_"))}
        self.nonce, self.n = os.urandom(4).hex(), 0
        # What scripts/runtime/identity says on stderr before every start of this artifact.
        self.identity = (f"rt-identity: ok manifest {self.asha} (supplied) matches rt/ + PROVENANCE; PROVENANCE = reviewed snapshot of "
                         f"{self.commit}; image {self.image} present\n")
        self.secrets, self.seen = set(), []  # what must not be in any output, and the outputs
        self.clients = []

    def docker(self, *args):
        return subprocess.run(["docker", *args], env=self.env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=T)

    def new(self, name):
        d = self.work / name
        d.mkdir(mode=0o700)
        return d

    # ── commands that end by themselves ──

    def command(self, tag, cmd, env=None):
        """Exit status, stdout (`events`) and stderr of one foreground command. The checks compare all three, whole."""
        p = subprocess.Popen(cmd, env=self.env | (env or {}), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            out, err = p.communicate(timeout=T)
        except subprocess.TimeoutExpired:  # it should have been refused, and runs: the client passes this on to the VM
            p.terminate()
            out, err = p.communicate(timeout=T)
            err += f"\n{tag}: did not end within {T} s"
        self.seen.append(out + err)
        return [p.returncode, events(out), err]

    def name(self, tag):
        return f"telelem-life-{self.nonce}-{tag}"

    def provision(self, tag, store, env=None):
        return self.command(tag, [ROOT / "scripts/route-store/provision", "--container-name", self.name(tag), "--store", store, *ROUTE, *CARD],
                            {"TELELEM_IMAGE": self.image} | (env or {}))

    def boot(self, tag, store, boot, tenant="local", env=None):
        """As `command`, but stderr without the identity line, which must be there first."""
        rc, out, err = self.command(tag, [ROOT / "scripts/route-store/boot-artifact", "--store", store, "--boot", boot, "--out", self.out,
                                          "--image-id", self.image, "--commit", self.commit, "--artifact-sha256", self.asha,
                                          "--boot-sha256", sha((boot / "manifest.json").read_bytes()), "--tenant", tenant, "--route", "chat",
                                          "--container-name", self.name(tag)], env)
        return [rc, out, err.removeprefix(self.identity) if err.startswith(self.identity) else f"no identity line first: {err}"]

    def altered(self, tag, replace=(), before=None, extra=()):
        """An environment whose `docker` changes the launcher's own `docker run`, and nothing else."""
        d = self.new(f"docker-{tag}")
        (d / "docker").write_text(f"""#!{sys.executable} -I
import os, sys
a = sys.argv[1:]
if a[:1] == ["run"]:
    for old, new in {list(replace)!r}:
        assert sum(old in x for x in a) == 1
        a = [x.replace(old, new) for x in a]
    if {before!r}:
        i = a.index({before!r})
        a[i:i] = {list(extra)!r}
os.execv({shutil.which("docker")!r}, ["docker"] + a)
""")
        (d / "docker").chmod(0o700)
        return {"PATH": f"{d}:{self.env['PATH']}"}

    # ── the gateway ──

    def up(self):
        """Starts `telelem up` and waits for "ready". Everything else is found through the files it names."""
        self.n += 1
        g = argparse.Namespace(tag=f"up{self.n}", o=self.work / f"up{self.n}.jsonl", e=self.work / f"up{self.n}.err")
        with open(g.o, "wb") as o, open(g.e, "wb") as e:
            g.client = subprocess.Popen([ROOT / "scripts/telelem", "up", "--sandbox", "--dir", self.sandbox, "--out", self.out, "--artifact-sha256",
                                         self.asha], env=self.env, stdin=subprocess.DEVNULL, stdout=o, stderr=e, start_new_session=True)
        self.clients.append(g)
        until = time.monotonic() + T
        while "ready" not in kinds(first := events(g.o.read_text())):
            if g.client.poll() is not None or time.monotonic() > until:
                raise RuntimeError(f"{g.tag} did not get ready (exit {g.client.returncode}): {g.e.read_text()[-1000:]}")
            time.sleep(0.1)
        assert kinds(first) == ["provisioned"] * (self.n == 1) + ["ready"], f"{g.tag}: not only its events on stdout: {first}"
        g.first, g.ready = first, first[-1]
        g.run = run = Path(re.search(r"this run: +(/\S+)$", g.e.read_text(), re.M)[1])
        g.launch = dict(x.split(" ", 1) for x in (run / "launch").read_text().splitlines())
        g.name, g.boot = g.launch["container"], run / "boot"
        self.secrets |= {(self.sandbox / f"keys/{k}-token").read_text() for k in ("client", "operator")}
        self.secrets |= set((g.boot / "downstream-key.pem").read_text().splitlines()[1:-1]) | {"PRIVATE KEY"}
        return g

    def writer(self, g):
        """(full container ID, host PID, start time) of the gateway that this run started, or an exception that says what is wrong."""
        store = self.sandbox / "store"
        ids = self.docker("ps", "-a", "--no-trunc", "--filter", f"name=^{g.name}$", "--format", "{{.ID}}")
        cid = ids.stdout.strip()
        assert ids.returncode == 0 and re.fullmatch(r"[0-9a-f]{64}", cid), f"no single container {g.name}: {ids}"
        got = self.docker("container", "inspect", cid)
        assert got.returncode == 0, got.stderr
        [c] = json.loads(got.stdout)
        mounted = [[m["Type"], m["Source"]] for m in c["Mounts"] if m["Destination"] == "/sbx/store"]
        assert [c["Id"], c["Name"], c["Config"]["Labels"].get("telelem.route-store"), c["Image"], c["State"]["Running"], mounted] == \
               [cid, f"/{g.name}", "boot-artifact", self.image, True, [["bind", str(store)]]], "the container is not this run's gateway"
        pid = c["State"]["Pid"]
        since = started(pid)
        assert os.path.basename(os.readlink(f"/proc/{pid}/exe")) == "beam.smp", "its process is not the VM"
        ns = re.search(r"^NSpid:\s*(.*)$", Path(f"/proc/{pid}/status").read_text(), re.M)[1].split()
        assert [ns[0], ns[-1]] == [str(pid), "1"], f"the VM is not PID 1: {ns}"
        assert cid in Path(f"/proc/{pid}/cgroup").read_text(), "the process is not in the container's cgroup"
        fds = fds_on(pid, store)
        assert len(fds) == 1 and locked(pid, fds[0], store), f"no single locked descriptor on the store: {fds}"
        assert holders(store) == [pid], f"the store is also held by {holders(store)}"
        assert started(pid) == since, "the process changed meanwhile"
        g.inspect = c
        return cid, pid, since

    def ended(self, g):
        """Exit status, and everything on stdout after "ready"."""
        return g.client.wait(T), self.later(g)

    def later(self, g):
        out = events(g.o.read_text())
        return out[len(g.first):] if out[:len(g.first)] == g.first else out

    def errors(self, g):
        """Everything that `up` wrote to stderr, and what it should have written."""
        first = f"telelem: first run: provisioning the route in {self.sandbox}\n" if g.tag == "up1" else ""
        return g.e.read_text(), (f"""{self.identity}{first}telelem: client key file:   {self.sandbox}/keys/client-token
telelem: operator key file: {self.sandbox}/keys/operator-token
telelem: this run:          {g.run}
telelem: container name:    {g.name}
telelem: stop it with SIGTERM to this process ({g.client.pid}); exit 75 means that the store is busy
{self.identity}""")

    def gone(self, g):
        ids = self.docker("ps", "-a", "--filter", f"name=^{g.name}$", "--format", "{{.ID}}")
        return [ids.returncode, ids.stdout]

    def apply(self, g, preferred):
        """An operator's change, acknowledged by the running gateway: the plan's digest and the record read back."""
        fixture = ROOT / "fixtures/wire"
        mounts = {HERE: "/lifecycle.py", (fixture / ".venv/bin/python").resolve().parents[1]: "/py", g.boot / "fixture-ca.pem": "/ca.pem",
                  self.sandbox / "keys/operator-token": "/operator-token"}
        cmd = ["run", "--rm", "--pull", "never", "--log-driver", "none", "--name", f"{g.name}-op", "--network", f"container:{g.name}", "--read-only",
               "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--user", f"{os.getuid()}:{os.getgid()}", "--workdir", "/", "--no-healthcheck"]
        for source, target in mounts.items():
            cmd += ["--mount", f"type=bind,source={source},target={target},readonly"]
        got = self.docker(*cmd, "--entrypoint", "/py/bin/python3.13", self.image, "-I", "-B", "/lifecycle.py", "--apply", str(g.ready["listener_port"]), preferred)
        self.seen.append(got.stdout + got.stderr)
        assert [got.returncode, got.stderr] == [0, ""], got.stderr[-1000:]
        return json.loads(got.stdout)

    # ── what is checked ──

    def life(self):
        """`up` four times on one directory, with two acknowledged changes, an orderly stop, a killed VM and a killed client."""
        store = self.sandbox / "store"
        stopped = {"event": "stopped", "reason": "sigterm", "store": "closed"}
        g = self.up()
        first = g.first[0]
        check("the first `up` provisions revision 1, with no plan applied", ["provisioned", 1, None],
              [first["event"], first["record"]["rev"], first["record"]["last_plan_digest"]])
        check("ready has the provisioned record", first["record"], g.ready["record"])
        cid, pid, _ = self.writer(g)
        check("the VM is the container's PID 1 and the only holder of the store, with one locked descriptor", [True, "1"], [pid > 1, g.ready["os_pid"]])
        self.settings(g)

        before = snapshot(store)
        check("provision against the running gateway: 75 and one line from the wrapper", [75, [], BUSY], self.provision("busy-provision", store))
        check("a second start against it: 75 and no output", [75, [], ""], self.boot("busy-boot", store, g.boot))
        check("neither changed the store", before, snapshot(store))

        ack = self.apply(g, "b")
        check("an operator's change is acknowledged: revision 2, lane b, the plan's digest", [2, "b", ack["plan_digest"]],
              [ack["record"]["rev"], ack["record"]["preferred"], ack["last_plan_digest"]])
        text = (store / "route.rec").read_text()
        check("the disk has exactly that record, and no temporary file", [True, ["route.rec"]],
              [f'"chat",2,["a","b"],"b",true,5000,2,"{ack["record"]["digest"]}"],"{ack["plan_digest"]}"]' in text, os.listdir(store)])
        before = snapshot(store)
        check("provision after the change: still 75", [75, [], BUSY], self.provision("busy-provision2", store))
        g.client.send_signal(signal.SIGTERM)
        check("SIGTERM to `up`: an orderly stop, exit 0", (0, [stopped]), self.ended(g))
        check("the container is gone, nobody holds the store, and the record is as acknowledged", [[0, ""], [], before],
              [self.gone(g), holders(store), snapshot(store)])

        g = self.up()
        check("the next `up` has the acknowledged revision and plan", [2, ack["record"]["digest"], ack["plan_digest"]],
              [g.ready["record"][k] for k in ("rev", "digest", "last_plan_digest")])
        check("and did not rewrite it", before, snapshot(store))
        ack = self.apply(g, "a")
        check("a second change is acknowledged: revision 3, lane a", [3, "a", ack["plan_digest"]],
              [ack["record"]["rev"], ack["record"]["preferred"], ack["last_plan_digest"]])
        before = snapshot(store)
        cid = self.same(g)
        check("docker kill of the VM, by the full ID", [0, cid], [(k := self.docker("kill", "--signal", "KILL", cid)).returncode, k.stdout.strip()])
        check("`up` reports the kill: 137, no event", (137, []), self.ended(g))
        check("the lock is free and the record as acknowledged", [[], before], [holders(store), snapshot(store)])

        g = self.up()
        want = [3, ack["record"]["digest"], ack["plan_digest"]]
        check("after the kill, `up` has the acknowledged revision and plan", want, [g.ready["record"][k] for k in ("rev", "digest", "last_plan_digest")])
        check("and did not rewrite it", before, snapshot(store))
        held = self.writer(g)
        g.client.kill()  # the docker client, not the VM
        g.client.wait(T)
        check("the client is killed: the container still runs, and its VM holds the store", held, self.writer(g))
        check("a new start meanwhile: 75", [75, [], ""], self.boot("orphan-boot", store, g.boot))
        check("so is provision, and the store is unchanged", [75, [], BUSY, before], [*self.provision("orphan-provision", store), snapshot(store)])
        cid = self.same(g)
        check("docker stop of that container, by the full ID", [0, cid], [(k := self.docker("stop", "--timeout", "30", cid)).returncode, k.stdout.strip()])
        check("the lock is free and the record unchanged", [[], before], [holders(store), snapshot(store)])
        check("the killed client wrote nothing after \"ready\"", [], self.later(g))

        g = self.up()
        check("`up` again: the same revision and plan", want, [g.ready["record"][k] for k in ("rev", "digest", "last_plan_digest")])
        g.client.send_signal(signal.SIGTERM)
        check("SIGTERM: an orderly stop, exit 0", (0, [stopped]), self.ended(g))
        check("the record is unchanged", before, snapshot(store))
        return g

    def same(self, g):
        """The full ID to act on: the gateway checked twice, and the same process both times."""
        one, two = self.writer(g), self.writer(g)
        assert one == two, "the gateway changed"
        return two[0]

    def settings(self, g):
        c = g.inspect
        h, conf = c["HostConfig"], c["Config"]
        check("container: network and its settings, log, root filesystem, capabilities, privileges, ports",
              ["none", {f"net.ipv4.{k}": v for k, v in SYSCTLS.items()}, "none", True, ["ALL"], ["no-new-privileges"], {}, True],
              [h["NetworkMode"], h["Sysctls"], h["LogConfig"]["Type"], h["ReadonlyRootfs"], h["CapDrop"], h["SecurityOpt"], h["PortBindings"] or {}, h["AutoRemove"]])
        check("container: its network really has these settings", SYSCTLS,
              {k: " ".join(self.docker("exec", c["Id"], "/bin/cat", f"/proc/sys/net/ipv4/{k}").stdout.split()) for k in SYSCTLS})
        ro = {"/opt/artifact/rt": self.out / "rt", "/opt/artifact/PROVENANCE": self.out / "PROVENANCE",
              "/opt/artifact/MANIFEST.sha256": self.out / "MANIFEST.sha256", "/opt/lock/with-route-store-lock": ROOT / "scripts/with-route-store-lock",
              "/sbx/boot": g.boot} | {f"/opt/route-store/{f}": ROOT / "scripts/route-store" / f for f in ("artifact_entry.sh", "boot_mounts.sh", "inetrc")}
        want = sorted([[t, "bind", str(s), False, "private"] for t, s in ro.items()] + [["/sbx/store", "bind", str(self.sandbox / "store"), True, "private"]])
        check("container: exactly these mounts, only the store writable", want,
              sorted([m["Destination"], m["Type"], m["Source"], m["RW"], m["Propagation"]] for m in c["Mounts"]))
        check("container: no mount carries a submount, and there is no other kind", [[True] * len(want), [], {}],
              [[(m.get("BindOptions") or {}).get("NonRecursive") for m in h["Mounts"]], h["Binds"] or [], h.get("Tmpfs") or {}])
        check("container: entry point, environment and arguments", [
            ["/usr/bin/env"], ["-i", "PATH=/usr/local/bin:/usr/bin:/bin", "HOME=/nonexistent", "LANG=C.UTF-8", "ERL_INETRC=/opt/route-store/inetrc",
                               "ERL_CRASH_DUMP_SECONDS=0", "/bin/sh", "/opt/route-store/artifact_entry.sh", "local", "chat", g.launch["boot_sha256"],
                               self.asha, self.commit], ["NONE"]],
              [conf["Entrypoint"], conf["Cmd"], (conf.get("Healthcheck") or {}).get("Test")])
        self.seen.append(json.dumps(c))
        # By the gateway's own CPUs, which need not be this process's, and the quota of its cgroup, if there is one. The VM refuses
        # to start unless it really has what its arguments say.
        pid = c["State"]["Pid"]
        args = Path(f"/proc/{pid}/cmdline").read_text().split("\0")
        cpus = len(os.sched_getaffinity(pid))
        own = re.search(r"^0::(/.*)$", Path(f"/proc/{pid}/cgroup").read_text(), re.M)
        limit = Path(f"/sys/fs/cgroup{own[1]}/cpu.max") if own else None
        if limit and limit.exists() and (quota := limit.read_text().split())[0] != "max":
            cpus = min(cpus, max(int(quota[0]) // int(quota[1]), 1))
        want = min(max(64 * (h["Memory"] // 2**20), 2**14), 2**20)
        check("the VM has a thread for each CPU of the box, and processes by its memory",
              [str(min(cpus, 1024)), str(2 ** (want - 1).bit_length())], [args[args.index(f) + 1] for f in ("-S", "-P")])

    def refusals(self, g):
        """Starts and provisions that must be refused, each on its own copy of the last store."""
        source, good = self.sandbox / "store/route.rec", g.boot

        def store(tag, *names):
            d = self.new(f"store-{tag}")
            for n in names:
                shutil.copy2(source, d / n)
            return d

        def boot(tag, edit=None, manifest=True):
            d = self.new(f"boot-{tag}")
            for f in good.iterdir():
                shutil.copy2(f, d / f.name)
            if edit:
                edit(d)
            if manifest:  # its digests follow the change, so that a later check is reached
                m = json.loads((d / "manifest.json").read_text())
                for role, n in ROLES.items():
                    b = (d / n).read_bytes()
                    m["files"][role] = {"bytes": len(b), "sha256": sha(b)}
                (d / "manifest.json").write_text(json.dumps(m, separators=(",", ":")))
            return d

        def text(name, old, new):
            def edit(d):
                was = (d / name).read_text()
                assert old in was
                (d / name).write_text(was.replace(old, new))
            return edit

        def refused(tag, d, call, want):
            before = snapshot(d)
            return tag, want, call(tag, d), before == snapshot(d)

        jobs = []

        def expect(tag, d, call, rc, *event, err=""):
            """The exit status, the one event if there is one, and all of stderr."""
            jobs.append((tag, d, call, [rc, [{"event": "error", "op": event[0], "reason": event[1]}] if event else [], err]))

        expect("start of a store without a route", store("empty"), lambda t, d: self.boot("empty", d, good), 3, "start", "not_provisioned")
        expect("a second provision", store("twice", "route.rec"), lambda t, d: self.provision("twice", d), 3, "provision", "already_provisioned",
               err="route-store: provision refused: :already_provisioned\n")
        for what, call in (("start", lambda t, d: self.boot("cut-start", d, good)), ("provision", lambda t, d: self.provision("cut-provision", d))):
            expect(f"{what} after an interrupted provision", store(f"cut-{what}", "route.rec.tmp"), call, 3, what, "interrupted_provision",
                   err="" if what == "start" else "route-store: provision refused: :interrupted_provision\n")

        # A wrapper that passes an open descriptor on without a lock: the writer must look for itself.
        fake = self.work / "unlocked"
        fake.write_text('#!/bin/bash\nd=$1; shift 2; exec {fd}<"$d"\nexport TELELEM_ROUTE_STORE_LOCK_FD=$fd TELELEM_ROUTE_STORE_LOCK_DIR=$d\nexec "$@"\n')
        fake.chmod(0o700)
        swap = [(f"{ROOT}/scripts/with-route-store-lock", str(fake))]
        expect("start without the lock", store("free-start", "route.rec.tmp"),
               lambda t, d: self.boot("free-start", d, good, env=self.altered("free-start", swap)), 4)
        expect("provision without the lock", store("free-provision", "route.rec.tmp"),
               lambda t, d: self.provision("free-provision", d, self.altered("free-provision", swap)), 4,
               err='route-store: this process does not hold the store lock on "/sbx/store"; run it through scripts/route-store\n')

        def stray(d):
            shutil.copy2(source, d / "route.rec")
        other = self.sandbox / "runs"
        other = next(r / "boot/downstream-key.pem" for r in sorted(other.iterdir()) if r / "boot" != good)
        boots = {
            "boot_dir_not_closed": boot("closed", stray),
            "file_digest_mismatch": boot("digest", text("bootstrap.json", "18443", "18445"), manifest=False),
            "file_mode": boot("mode", lambda d: (d / "downstream-key.pem").chmod(0o644)),
            "bootstrap_tenant": boot("tenant", text("bootstrap.json", '"tenant_id":"local"', '"tenant_id":"other"')),
            "downstream_key_mismatch": boot("key", lambda d: shutil.copy2(other, d / "downstream-key.pem"))}
        for code, d in boots.items():
            expect(f"boot inputs: {code}", store(code, "route.rec"), lambda t, s, d=d, c=code: self.boot(c, s, d), 5, "boot", code)
        expect("boot inputs: manifest_tenant", store("manifest_tenant", "route.rec"), lambda t, s: self.boot("manifest_tenant", s, good, tenant="other"),
               5, "boot", "manifest_tenant")

        # The launcher's own docker command with one thing changed. The control shows that the change is what is refused.
        inetrc = self.work / "inetrc"
        inetrc.write_bytes((ROOT / "scripts/route-store/inetrc").read_bytes() + b"\n")
        entry = {
            "entry_env_unexpected": self.altered("env", before="/bin/sh", extra=["EXTRA=1"]),
            "entry_resolver_unpinned": self.altered("resolver", [(f"{ROOT}/scripts/route-store/inetrc", str(inetrc))]),
            "entry_mount_unexpected": self.altered("mount", before="--entrypoint", extra=["--mount", f"type=bind,source={inetrc},target=/opt/extra,readonly,{BIND}"]),
            "entry_mount_app_mode": self.altered("rw", [("target=/sbx/boot,readonly,", "target=/sbx/boot,")])}
        expect("control: docker replaced, nothing changed", store("control"), lambda t, d: self.boot("control", d, good, env=self.altered("control")),
               3, "start", "not_provisioned")
        for code, env in entry.items():
            expect(code, store(code, "route.rec"), lambda t, d, env=env, c=code: self.boot(c, d, good, env=env), 5,
                   err=f"route-store: boot refused: {code}\n")

        with ThreadPoolExecutor(4) as pool:
            for tag, want, got, same in pool.map(lambda j: refused(*j), jobs):
                check(f"{tag}: exit, all of stdout and stderr, store unchanged", [want, True], [got, same])

    def held_outside(self, g):
        """A writer on the host holds an empty store. The wrapper in the container sees the same lock."""
        d = self.new("store-held")
        holder = subprocess.Popen([ROOT / "scripts/with-route-store-lock", d, "--", "/bin/sh", "-c", "echo ready; read -r _"], env=self.env,
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        try:
            check("a writer on the host has the lock", "ready\n", holder.stdout.readline())
            check("provision meanwhile: 75 and one line from the wrapper", [75, [], BUSY], self.provision("held-provision", d))
            check("start meanwhile: 75 and no output", [75, [], ""], self.boot("held-start", d, g.boot))
            check("nothing was written", [], os.listdir(d))
        finally:
            rest, _ = holder.communicate("go\n", timeout=T)
        rc, out, err = self.provision("after-held", d)
        check("provision once it is released", [0, ["provisioned"], "", 0, ""], [rc, kinds(out), err, holder.returncode, rest])

    def unread(self):
        """SIGTERM while nobody reads the events and every pipe on their way is full. Docker itself then waits for its reader, so
        the VM's own process is watched, and its exit status is read once there is one."""
        r, w = os.pipe()
        log = self.work / "unread.err"
        with open(log, "wb") as e:
            client = subprocess.Popen([ROOT / "scripts/telelem", "up", "--sandbox", "--dir", self.sandbox, "--out", self.out, "--artifact-sha256",
                                       self.asha], env=self.env, stdin=subprocess.DEVNULL, stdout=w, stderr=e, start_new_session=True)
        os.close(w)
        try:
            with open(r, "rb", buffering=0) as out:
                first = b""
                while not first.endswith(b"\n"):
                    assert (more := out.read(4096)), "it did not get ready"
                    first += more
                name = re.search(r"^telelem: container name: +(\S+)$", log.read_text(), re.M)[1]
                [c] = json.loads(self.docker("container", "inspect", name).stdout)
                pid = c["State"]["Pid"]
                # From inside, page by page, until nothing has moved on for a second.
                fill = """n=0; all=0
                while [ $n -lt 5 ]; do
                  k=$(LC_ALL=C dd if=/dev/zero of=/proc/1/fd/3 bs=4096 oflag=nonblock conv=nocreat,notrunc 2>&1 | sed -n 's/+0 records out//p')
                  all=$((all + k)); n=$((n + 1)); [ "$k" = 0 ] || n=0; sleep 0.2
                done; echo $all"""
                pages = int(self.docker("exec", c["Id"], "/bin/bash", "-c", fill).stdout)
                start = time.monotonic()
                sent = self.docker("kill", "--signal", "TERM", c["Id"]).returncode
                while Path(f"/proc/{pid}").exists() and time.monotonic() < start + T:
                    time.sleep(0.01)
                took = time.monotonic() - start
                say(note="SIGTERM with full pipes: pages that nobody read, seconds until the VM was gone", got=[pages, round(took, 2)])
                check("SIGTERM with full pipes: the VM is gone within 10 s, and nobody holds the store", [0, True, []],
                      [sent, took < 10, holders(self.sandbox / "store")])
                rest = b"".join(iter(lambda: out.read(65536), b""))
            check("and its exit status says that \"stopped\" could not be written", [1, ["ready"], b""],
                  [client.wait(T), kinds(events(first.decode())), rest.strip(b"\0")])
            self.seen += [first.decode(), log.read_text()]
        finally:
            if client.poll() is None:
                client.terminate()

    def main(self):
        self.work.chmod(0o700)
        self.sandbox = self.work / "sandbox"
        try:
            g = self.life()
            self.unread()
            self.held_outside(g)
            self.refusals(g)
            self.seen += [f.read_text() for g in self.clients for f in (g.o, g.e)]
            got, want = zip(*map(self.errors, self.clients))
            check("each `up` wrote its own lines to stderr, and nothing else", want, got)
            check("no key and no private key in any output", 0, sum(s in x for x in self.seen for s in self.secrets))
        except Exception as e:
            say(broke=type(e).__name__, text=str(e)[-2000:])
            check("the lifecycle ran to its end", True, False)
        finally:
            self.clean()
        say(event="end", checks=total, failed=failed)
        return 1 if failed else 0

    def clean(self):
        """Only after a failure is there anything to stop here."""
        for g in self.clients:
            if g.client.poll() is None:
                g.client.terminate()
                try:
                    g.client.wait(30)
                except subprocess.TimeoutExpired:
                    pass
            if hasattr(g, "name") and self.gone(g) != [0, ""]:
                try:
                    self.docker("stop", "--timeout", "30", self.same(g))
                except Exception as e:
                    say(note=f"container {g.name} was left alone: see \"manual recovery\" in scripts/route-store/launch", got=str(e)[-500:])


def operate(port, preferred):
    """In a container in the gateway's network: read, plan and apply the route as the operator, then read it again."""
    ctx, key = ssl.create_default_context(cafile="/ca.pem"), open("/operator-token").read()

    def op(verb, **body):
        r = urllib.request.Request(f"https://localhost:{port}/v1/ops/{verb}", json.dumps({"route_id": "chat"} | body).encode(),
                                   {"authorization": f"Bearer {key}", "content-type": "application/json"})
        with urllib.request.urlopen(r, context=ctx, timeout=20) as answer:
            return json.load(answer)
    change = {"expected_rev": op("read")["effective_revision"]["rev"], "preferred": preferred}
    done = op("apply", **change, plan_digest=op("plan", **change)["plan_digest"])
    now = op("read")
    assert done["effective_revision"] == now["effective_revision"]
    print(json.dumps({"plan_digest": done["plan_digest"], "record": now["effective_revision"], "last_plan_digest": now["last_plan_digest"]}))


if __name__ == "__main__":
    if sys.argv[1:2] == ["--apply"]:
        operate(sys.argv[2], sys.argv[3])
        sys.exit()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--artifact-sha256", required=True)
    ap.add_argument("--work", type=Path, required=True)
    os.umask(0o077)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))  # so that clean() still runs
    sys.exit(Life(ap.parse_args()).main())
