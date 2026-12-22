"""Client for a provisioned Linux shared-selector supervisor (protocol v2)."""

import array
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import socket
import stat
import struct
import sys
import time

from catalog_shared_selector_s3 import require

BUILD_KEYS = ("source_sha", "source_tree", "binary_sha256", "lockfile_sha256", "toolchain_sha256")
CREDS = struct.Struct("3i")
ROOT_UID = ROOT_GID = 0
CONTROL_LIMIT = 4096
LOG_LIMIT = 8 * 1024 * 1024
IO_TIMEOUT = 5
CLEANUP_BUDGET = 25


def object_from_bytes(raw):
    def unique(pairs):
        fields = dict(pairs)
        require(len(fields) == len(pairs), "duplicate control field")
        return fields

    fields = json.loads(raw.decode("utf-8"), object_pairs_hook=unique)
    require(isinstance(fields, dict), "control record is not an object")
    return fields


def rooted_path(path, leaf_kind, *, owner=None):
    require(path.is_absolute() and path.resolve(strict=True) == path, "aliased Linux path")
    for entry in (path, *path.parents):
        info = entry.lstat()
        kind = leaf_kind if entry == path else stat.S_ISDIR
        require(kind(info.st_mode) and info.st_uid in (ROOT_UID, owner)
                and not info.st_mode & 0o022, "untrusted Linux path")
    return path


def approved_launch(config, evidence):
    require(sys.platform == "linux", "Linux supervisor requires Linux")
    require(set(config) == {"socket", "access_gid", "profile_sha256", "operator_uid", "actor_uid",
                            "supervisor_evidence_root", "handoff_root"}, "invalid Linux launch policy")
    operator_uid, actor_uid, access_gid = (config[key] for key in ("operator_uid", "actor_uid", "access_gid"))
    require(all(type(value) is int and 0 < value < 2**31 for value in (operator_uid, actor_uid, access_gid))
            and operator_uid == os.getuid() == os.geteuid() and actor_uid != operator_uid
            and os.getgid() == os.getegid() and access_gid in {os.getgid(), *os.getgroups()},
            "Linux operator and actor identities are not isolated")
    require(re.fullmatch(r"[0-9a-f]{64}", config["profile_sha256"]), "invalid Linux profile pin")
    endpoint = Path(config["socket"])
    rooted_path(endpoint.parent, stat.S_ISDIR)
    info = endpoint.lstat()
    require(stat.S_ISSOCK(info.st_mode) and info.st_uid == ROOT_UID and info.st_gid == access_gid
            and stat.S_IMODE(info.st_mode) == 0o660, "untrusted Linux socket")
    handoff = rooted_path(Path(config["handoff_root"]), stat.S_ISDIR)
    info = handoff.lstat()
    require(info.st_gid == access_gid and stat.S_IMODE(info.st_mode) == 0o750, "handoff root is not private")
    # The operator cannot traverse the supervisor's root-private provision.
    source = Path(config["supervisor_evidence_root"])
    require(str(source) == config["supervisor_evidence_root"]
            and source.is_absolute() and source != Path("/") and ".." not in source.parts
            and not (source.is_relative_to(handoff) or handoff.is_relative_to(source)),
            "invalid supervisor evidence root")
    rooted_path(evidence, stat.S_ISDIR, owner=operator_uid)
    info = evidence.lstat()
    require(info.st_uid == operator_uid and stat.S_IMODE(info.st_mode) == 0o700,
            "operator evidence is not private")


def receive(channel):
    raw, control, flags, _ = channel.recvmsg(
        CONTROL_LIMIT, socket.CMSG_SPACE(CREDS.size), socket.MSG_CMSG_CLOEXEC,
    )
    for level, kind, data in control:
        if (level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS):
            descriptors = array.array("i")
            descriptors.frombytes(data)
            for fd in descriptors:
                os.close(fd)
    require(raw and not flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC)
            and len(control) == 1 and control[0][:2] == (socket.SOL_SOCKET, socket.SCM_CREDENTIALS)
            and len(control[0][2]) == CREDS.size, "missing or invalid Linux control packet")
    peer = CREDS.unpack(control[0][2])
    require(peer[0] > 0 and peer[1:] == (ROOT_UID, ROOT_GID), "untrusted Linux packet sender")
    return object_from_bytes(raw), peer


def validate_status(status, build, config, supervisor_pid):
    require(set(status) == {
        "version", "profile_sha256", "build", "operator", "interrupt_signal", "actor", "returncode",
        "outcome", "failure_stage", "resource_limited", "log_complete", "log_sha256",
        "cgroup", "cgroup_quiescent", "cgroup_events",
    }, "invalid Linux status fields")
    require(type(status["version"]) is int and status["version"] == 2
            and status["profile_sha256"] == config["profile_sha256"] and status["build"] == build,
            "Linux receipt profile or build pin mismatch")
    operator = dict(pid=os.getpid(), uid=os.getuid(), gid=os.getgid())
    require(status["operator"] == operator and all(type(value) is int for value in status["operator"].values()),
            "Linux receipt belongs to a different operator process")
    outcome, code, actor = (status[key] for key in ("outcome", "returncode", "actor"))
    require(outcome in ("exited", "setup_failed", "interrupted", "launcher_closed", "invalid_lease",
                        "timeout", "evidence_failed"), "invalid Linux actor outcome")
    if outcome == "exited":
        require(type(code) is int and -64 <= code <= 255 and actor is not None, "missing Linux exit binding")
    else:
        require(code is None, "unexpected Linux exit code")
    if actor is not None:
        require(isinstance(actor, dict) and set(actor) == {
            "host_pid", "namespace_pid", "namespace_init_host_pid", "uid", "session_keyring_id",
        } and all(type(value) is int and 0 < value < 2**31 for value in actor.values()),
                "incomplete Linux actor PID binding")
        host, init = actor["host_pid"], actor["namespace_init_host_pid"]
        require(actor["uid"] == config["actor_uid"] and actor["namespace_pid"] > 1
                and len({host, init, supervisor_pid, operator["pid"]}) == 4 and min(host, init) > 1,
                "invalid Linux actor PID binding")
    interruption = status["interrupt_signal"]
    require((type(interruption) is int and interruption in (2, 15)) if outcome == "interrupted"
            else interruption is None, "invalid Linux interruption receipt")
    stage = status["failure_stage"]
    require(stage in ("namespace_setup", "pid_binding", "exit_record", "log_limit") if outcome == "evidence_failed"
            else stage is None, "invalid Linux failure stage")
    complete, digest = status["log_complete"], status["log_sha256"]
    require(type(status["resource_limited"]) is bool and type(complete) is bool
            and (isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest) if complete else digest is None),
            "invalid Linux log receipt")
    events = status["cgroup_events"]
    require(status["cgroup_quiescent"] is True and isinstance(events, str) and len(events) < 1024
            and re.fullmatch(r"(?:[a-z_]+ [0-9]+\n)+", events)
            and [line for line in events.splitlines() if line.startswith("populated ")] == ["populated 0"]
            and isinstance(status["cgroup"], str) and re.fullmatch(r"[\w.-]{1,255}", status["cgroup"], re.ASCII),
            "Linux cgroup cleanup was not confirmed")


def private_read(path, config, limit):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        require(stat.S_ISREG(info.st_mode) and info.st_uid == ROOT_UID and info.st_gid == config["access_gid"]
                and stat.S_IMODE(info.st_mode) == 0o640 and info.st_nlink == 1 and info.st_size <= limit,
                "untrusted Linux evidence file")
        data = stream.read(limit + 1)
    require(len(data) == info.st_size, "Linux evidence size changed")
    return data


def run_directory(config, path):
    source = Path(path)
    require(str(source) == path and source.parent == Path(config["supervisor_evidence_root"])
            and re.fullmatch(r"selector-run-[a-z0-9_]{8}", source.name), "unbound Linux evidence directory")
    destination = Path(config["handoff_root"]) / source.name
    deadline = time.monotonic() + IO_TIMEOUT
    while True:
        try:
            rooted_path(destination, stat.S_ISDIR)
            break
        except FileNotFoundError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.02)
    info = destination.lstat()
    require(stat.S_IMODE(info.st_mode) == 0o750 and info.st_gid == config["access_gid"],
            "Linux run handoff is not private")
    return destination


def launch(config, build, admission, session, timeout):
    request = json.dumps(dict(build=build, admission=admission, session=session, timeout_seconds=timeout)).encode()
    require(len(request) <= 32 * 1024, "Linux request exceeds protocol limit")
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as channel:
        channel.settimeout(IO_TIMEOUT)
        channel.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        channel.connect(config["socket"])
        listener = CREDS.unpack(channel.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, CREDS.size))
        require(listener[0] > 0 and listener[1:] == (ROOT_UID, ROOT_GID), "untrusted Linux socket peer")
        greeting, sender = receive(channel)
        require(greeting == {"version": 2, "profile_sha256": config["profile_sha256"]}
                and type(greeting["version"]) is int, "Linux supervisor greeting differs from approval")
        require(channel.send(request) == len(request), "incomplete Linux request")
        # Closing on interruption or lost response cancels the lease. Only a
        # terminal packet can establish cleanup; disconnection cannot.
        channel.settimeout(timeout + CLEANUP_BUDGET)
        status, terminal_sender = receive(channel)
        require(terminal_sender == sender, "Linux supervisor identity changed")
        path = status.pop("evidence_directory")
        validate_status(status, build, config, sender[0])
    directory = run_directory(config, path)
    disk = object_from_bytes(private_read(directory / "actor-status.json", config, CONTROL_LIMIT))
    validate_status(disk, build, config, sender[0])
    require(disk == status, "private Linux status differs from authenticated receipt")
    return status, directory


def actor_log(config, status, directory):
    require(status["log_complete"], "Linux actor log is incomplete")
    log = private_read(directory / "actor.log", config, LOG_LIMIT)
    require(sha256(log).hexdigest() == status["log_sha256"], "Linux actor log digest mismatch")
    return log
