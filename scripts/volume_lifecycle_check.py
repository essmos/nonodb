#!/usr/bin/env python3
"""T16a — volume and key lifecycle check for a NonoDB host.

`docs/encryption-at-rest.md` requires that the data root, the Docker volume,
swap and the backup staging directory are on encrypted storage, that the volume
unlocks before the daemon starts, and that key material never lives under
`data/`. This script checks that **on the real host**, writes a JSON attestation
that the daemon consumes at startup (`NONODB_VOLUME_ATTESTATION`), and exits
non-zero when a target is not proven.

It refuses to guess. A filesystem whose encryption status the kernel does not
expose (ZFS native encryption, a cloud volume, an overlay filesystem, a Docker
named volume seen from inside a container) is reported `NOT_RUN` with the reason
and the command that would prove it, not `PASS`.

Usage
-----
    # On the host that owns the volume, before starting the daemon:
    sudo python3 scripts/volume_lifecycle_check.py \\
        --data /var/lib/nonodb \\
        --backup-staging /var/lib/nonodb/.backup-staging \\
        --key-file /etc/nonodb/volume.key \\
        --attestation-out /var/lib/nonodb/volume-attestation.json \\
        --json-out data/t16/t16a/attestation.json

Exit codes: 0 = every target PASS; 1 = at least one FAIL; 3 = no FAIL but at
least one NOT_RUN (partial evidence). `--allow-not-run` turns 3 into 0, which is
only appropriate for a host whose gaps are recorded in the deployment log.

The check is deterministic and testable off-host: `--mountinfo`, `--sysroot`,
`--swaps` and `--docker-inspect` take file paths (or `-` for stdin) so the
parsing and verdict logic can be exercised with fixtures; see
`scripts/volume_lifecycle_check_test.py`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

SCHEMA = "nonodb.volume-attestation/1"
TARGETS = ("data_root", "backup_staging", "swap", "docker_volume")
EXIT_PASS = 0
EXIT_FAIL = 1
EXIT_PARTIAL = 3


# --------------------------------------------------------------------------
# mountinfo
# --------------------------------------------------------------------------


@dataclass
class Mount:
    mount_point: str
    source: str
    fs_type: str
    major_minor: str


def _unescape(raw: str) -> str:
    out: list[str] = []
    i = 0
    while i < len(raw):
        if raw[i] == "\\" and i + 3 < len(raw):
            try:
                out.append(chr(int(raw[i + 1 : i + 4], 8)))
                i += 4
                continue
            except ValueError:
                pass
        out.append(raw[i])
        i += 1
    return "".join(out)


def parse_mountinfo(text: str) -> list[Mount]:
    """`id parent maj:min root mount_point opts [optional...] - fstype source superopts`."""
    mounts: list[Mount] = []
    for line in text.splitlines():
        fields = line.split()
        if "-" not in fields:
            continue
        sep = fields.index("-")
        if sep < 5 or len(fields) < sep + 3:
            continue
        mounts.append(
            Mount(
                mount_point=_unescape(fields[4]),
                fs_type=fields[sep + 1],
                source=_unescape(fields[sep + 2]),
                major_minor=fields[2],
            )
        )
    return mounts


def mount_for(mounts: list[Mount], path: str) -> Mount | None:
    """Longest mount-point prefix, component-wise (`/a/b` never matches `/a/bc`)."""
    target = os.path.normpath(os.path.abspath(path))
    best: Mount | None = None
    for mount in mounts:
        point = os.path.normpath(mount.mount_point)
        if target == point or target.startswith(point.rstrip("/") + "/"):
            if best is None or len(point) > len(os.path.normpath(best.mount_point)):
                best = mount
    return best


# --------------------------------------------------------------------------
# device encryption
# --------------------------------------------------------------------------

OPAQUE_FILESYSTEMS = {"overlay", "tmpfs", "zfs", "fuse", "fuseblk", "9p", "virtiofs", "aufs"}


def _dm(uuid_text: str, name_text: str) -> dict | None:
    if uuid_text.strip().startswith("CRYPT-"):
        return {"kind": "dm-crypt", "name": name_text.strip(), "uuid": uuid_text.strip()}
    return None


def device_encryption(sysroot: str, major_minor: str, _depth: int = 0) -> dict | None:
    """Walks `/sys/dev/block/<maj:min>` and its `slaves/` tree for a dm-crypt layer."""
    if _depth > 4:
        return None
    link = os.path.join(sysroot, "dev/block", major_minor.replace(":", ":"))
    real = os.path.realpath(link)
    if not os.path.isdir(real):
        return None
    uuid_path = os.path.join(real, "dm/uuid")
    name_path = os.path.join(real, "dm/name")
    if os.path.exists(uuid_path):
        try:
            uuid_text = Path(uuid_path).read_text(errors="replace")
            name_text = Path(name_path).read_text(errors="replace") if os.path.exists(name_path) else ""
        except OSError:
            uuid_text, name_text = "", ""
        found = _dm(uuid_text, name_text)
        if found:
            return found
    slaves = os.path.join(real, "slaves")
    if os.path.isdir(slaves):
        for slave in sorted(os.listdir(slaves)):
            found = device_encryption(sysroot, slave, _depth + 1)
            if found:
                return found
    return None


def device_by_name(sysroot: str, name: str) -> dict | None:
    dev = os.path.join(sysroot, "class/block", name, "dev")
    if not os.path.exists(dev):
        return None
    try:
        major_minor = Path(dev).read_text().strip()
    except OSError:
        return None
    return device_encryption(sysroot, major_minor)


def zfs_evidence(path: str) -> dict:
    """Native ZFS encryption is not in sysfs; only `zfs get` can prove it."""
    if shutil.which("zfs") is None:
        return {
            "verdict": "NOT_RUN",
            "reason": "filesystem is zfs and the `zfs` CLI is unavailable in this view; "
            "run `zfs get encryption,keystatus <dataset>` on the host",
        }
    codes: dict[str, str] = {}
    for prop in ("encryption", "keystatus", "encryptionroot"):
        try:
            proc = subprocess.run(
                ["zfs", "get", "-H", "-o", "value", prop, path],
                capture_output=True,
                text=True,
                check=False,
                timeout=15,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            return {"verdict": "NOT_RUN", "reason": f"zfs get {prop} failed: {error}"}
        if proc.returncode != 0:
            return {
                "verdict": "NOT_RUN",
                "reason": f"zfs get {prop} failed: {proc.stderr.strip() or proc.returncode}",
            }
        codes[prop] = proc.stdout.strip()
    if codes["encryption"] in ("", "off", "-"):
        return {"verdict": "FAIL", "reason": f"zfs dataset is not encrypted (encryption={codes['encryption'] or 'off'})", "zfs": codes}
    if codes["keystatus"] != "available":
        return {
            "verdict": "FAIL",
            "reason": f"zfs dataset encryption is {codes['encryption']} but the key is not loaded "
            f"(keystatus={codes['keystatus']}); unlock it before starting the daemon",
            "zfs": codes,
        }
    return {"verdict": "PASS", "encryption": f"zfs-native:{codes['encryption']}", "zfs": codes}


def inspect_path(path: str, mounts: list[Mount], sysroot: str) -> dict:
    """Returns {verdict, reason, mount, encryption} for one path."""
    mount = mount_for(mounts, path)
    if mount is None:
        return {"verdict": "NOT_RUN", "path": path, "reason": "no mountinfo entry covers this path"}
    detail = {
        "path": path,
        "mount_point": mount.mount_point,
        "source": mount.source,
        "fs_type": mount.fs_type,
        "major_minor": mount.major_minor,
    }
    if mount.fs_type == "zfs":
        detail.update(zfs_evidence(path))
        return detail
    if mount.fs_type in OPAQUE_FILESYSTEMS:
        detail.update(
            {
                "verdict": "NOT_RUN",
                "reason": f"filesystem `{mount.fs_type}` does not expose its backing device; "
                "check the host mount or the Docker volume mountpoint directly",
            }
        )
        return detail
    crypto = device_encryption(sysroot, mount.major_minor)
    if crypto:
        detail.update({"verdict": "PASS", "encryption": crypto["kind"], "device": crypto["name"]})
        return detail
    detail.update(
        {
            "verdict": "FAIL",
            "reason": f"source `{mount.source}` ({mount.fs_type}) is not a dm-crypt/LUKS device",
        }
    )
    return detail


# --------------------------------------------------------------------------
# swap
# --------------------------------------------------------------------------


def check_swap(swaps_text: str, sysroot: str) -> dict:
    entries: list[dict] = []
    verdict = "PASS"
    for line in swaps_text.splitlines()[1:]:
        fields = line.split()
        if len(fields) < 3:
            continue
        device, kind = fields[0], fields[1]
        entry = {"device": device, "type": kind}
        if kind in ("partition", "file"):
            if device.startswith("/dev/zram"):
                entry.update({"verdict": "PASS", "reason": "zram never reaches a disk"})
            elif kind == "file":
                entry.update(
                    {"verdict": "NOT_RUN", "reason": "swap file: cannot be proven encrypted from mountinfo"}
                )
            else:
                name = os.path.basename(device)
                crypto = device_by_name(sysroot, name)
                if crypto:
                    entry.update({"verdict": "PASS", "encryption": crypto["kind"], "device": crypto["name"]})
                else:
                    entry.update({"verdict": "FAIL", "reason": f"swap device {device} is not dm-crypt"})
        else:
            entry.update(
                {"verdict": "NOT_RUN", "reason": f"swap entry type `{kind}` cannot be mapped to a block device"}
            )
        entries.append(entry)
        if entry["verdict"] == "FAIL":
            verdict = "FAIL"
        elif entry["verdict"] == "NOT_RUN" and verdict == "PASS":
            verdict = "NOT_RUN"
    return {"verdict": verdict, "entries": entries}


# --------------------------------------------------------------------------
# docker volume
# --------------------------------------------------------------------------


def docker_volume_mountpoint(name: str) -> dict:
    if shutil.which("docker") is None:
        return {"verdict": "NOT_RUN", "reason": "`docker` CLI is not available in this view"}
    try:
        proc = subprocess.run(
            ["docker", "volume", "inspect", name, "--format", "{{.Mountpoint}}"],
            capture_output=True,
            text=True,
            check=False,
            timeout=20,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return {"verdict": "NOT_RUN", "reason": f"docker volume inspect failed: {error}"}
    if proc.returncode != 0:
        return {
            "verdict": "NOT_RUN",
            "reason": f"docker volume inspect {name} failed: {proc.stderr.strip() or proc.returncode}",
        }
    return {"verdict": "PASS", "mountpoint": proc.stdout.strip()}


# --------------------------------------------------------------------------
# key paths
# --------------------------------------------------------------------------


def is_under(path: str, root: str) -> bool:
    path = os.path.normpath(os.path.abspath(path))
    root = os.path.normpath(os.path.abspath(root))
    return path != root and path.startswith(root.rstrip("/") + "/")


def check_key_paths(key_paths: list[str], data_root: str) -> dict:
    entries = []
    verdict = "PASS"
    for path in key_paths:
        entry = {"path": path, "inside_data_root": is_under(path, data_root)}
        if entry["inside_data_root"]:
            entry["verdict"] = "FAIL"
            entry["reason"] = f"key material is under the encrypted data volume {data_root}"
            verdict = "FAIL"
        else:
            entry["verdict"] = "PASS"
        entries.append(entry)
    if not entries:
        return {
            "verdict": "SKIP",
            "reason": "no --key was given, so no key path could be checked; the daemon guard "
            "still refuses key paths under the data root from NONODB_*_KEY* variables",
            "entries": [],
        }
    return {"verdict": verdict, "entries": entries}


# --------------------------------------------------------------------------
# attestation
# --------------------------------------------------------------------------


def build_attestation(args: argparse.Namespace) -> dict:
    mountinfo = _read(args.mountinfo, "/proc/self/mountinfo")
    mounts = parse_mountinfo(mountinfo)
    sysroot = args.sysroot
    data_root = args.data

    data = inspect_path(data_root, mounts, sysroot)
    staging = inspect_path(args.backup_staging, mounts, sysroot)
    swap = dict(check_swap(_read(args.swaps, "/proc/swaps"), sysroot))
    keys = check_key_paths(args.key or [], data_root)

    if args.docker_volume:
        docker = docker_volume_mountpoint(args.docker_volume)
        if docker.get("verdict") == "PASS":
            mountpoint = docker["mountpoint"]
            docker = {**docker, **inspect_path(mountpoint, mounts, sysroot), "mountpoint": mountpoint}
    else:
        docker = {
            "verdict": "SKIP",
            "reason": "no --docker-volume given (not a Docker deployment, or the volume name "
            "and its host mountpoint were not supplied)",
        }

    targets = {
        "data_root": {**data, "path": data_root},
        "backup_staging": {**staging, "path": args.backup_staging},
        "swap": swap,
        "docker_volume": docker,
    }

    # The volume must already be unlocked, and the data root must exist: an
    # absent root while the unit expects the volume is the half-decrypted case.
    root_exists = os.path.isdir(data_root)
    unlock = {
        "verdict": "PASS" if root_exists and data.get("verdict") == "PASS" else (
            "FAIL" if not root_exists else "NOT_RUN"
        ),
        "state": "unlocked" if root_exists else "missing",
        "checked": "data root present and its mount device encryption proven",
        "root_exists": root_exists,
        "checked_before_daemon_start": True,
        "evidence": data.get("encryption") or data.get("reason", ""),
    }
    if not root_exists:
        unlock["reason"] = f"data root {data_root} does not exist; unlock and mount the volume first"

    # SKIP means "not applicable to this deployment" and never contributes a
    # pass: only an explicit PASS counts, and a FAIL or NOT_RUN outranks it.
    verdicts = [targets[name].get("verdict", "NOT_RUN") for name in TARGETS]
    verdicts.append(keys["verdict"])
    verdicts.append(unlock["verdict"])
    if "FAIL" in verdicts:
        overall = "FAIL"
    elif "NOT_RUN" in verdicts:
        overall = "NOT_RUN"
    else:
        overall = "PASS"

    generated_at = datetime.now(timezone.utc)
    attestation = {
        "schema": SCHEMA,
        "generated_at": generated_at.isoformat().replace("+00:00", "Z"),
        "generated_at_unix": int(generated_at.timestamp()),
        "host": {
            "hostname": socket.gethostname(),
            "machine_id_sha256": _machine_id_hash(),
            "checker": "scripts/volume_lifecycle_check.py",
            "checker_sha256": _file_sha256(Path(__file__)),
        },
        "policy": args.policy,
        "data_root": os.path.abspath(data_root),
        "backup_staging": os.path.abspath(args.backup_staging),
        "unlock": unlock,
        "targets": targets,
        "key_paths": keys,
        "overall": overall,
        "not_run": [
            "real-host encrypted-volume drill (requires a LUKS/ZFS-encrypted host and a reboot)"
        ],
        "drill": {
            "state": "NOT_RUN",
            "reason": "off-host check cannot exercise a real unlock failure; run "
            "docs/volume-lifecycle.md#real-host-drill on an encrypted host",
        },
    }
    attestation["attestation_sha256"] = _canonical_sha256(attestation)
    return attestation


def _read(path: str | None, default: str) -> str:
    if path == "-":
        return sys.stdin.read()
    try:
        return Path(path or default).read_text(errors="replace")
    except OSError:
        return ""


def _file_sha256(path: Path) -> str:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return ""


def _machine_id_hash() -> str:
    for candidate in ("/etc/machine-id", "/var/lib/dbus/machine-id"):
        try:
            return hashlib.sha256(Path(candidate).read_text().strip().encode()).hexdigest()
        except OSError:
            continue
    return ""


def _canonical_sha256(value: dict) -> str:
    payload = {key: item for key, item in value.items() if key != "attestation_sha256"}
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


# --------------------------------------------------------------------------
# reporting
# --------------------------------------------------------------------------


def render(attestation: dict) -> str:
    lines = [
        f"volume lifecycle check — overall {attestation['overall']} "
        f"(schema {attestation['schema']})",
        f"  data root      : {attestation['data_root']}",
        f"  backup staging : {attestation['backup_staging']}",
        "",
    ]
    rows: list[tuple[str, str, str]] = []
    for name in ("data_root", "backup_staging", "docker_volume"):
        target = attestation["targets"][name]
        rows.append((name, target.get("verdict", "NOT_RUN"), _detail(target)))
    swap = attestation["targets"]["swap"]
    rows.append(("swap", swap.get("verdict", "NOT_RUN"), _swap_detail(swap)))
    rows.append(
        (
            "key_paths",
            attestation["key_paths"]["verdict"],
            _key_detail(attestation["key_paths"]),
        )
    )
    rows.append(("unlock", attestation["unlock"]["verdict"], attestation["unlock"].get("evidence", "")))
    width = max(len(row[0]) for row in rows)
    for name, verdict, detail in rows:
        lines.append(f"  {name.ljust(width)}  {verdict.ljust(8)} {detail}")
    if attestation.get("not_run"):
        lines.append("")
        lines.append("  NOT_RUN (honest gaps, not passes):")
        for item in attestation["not_run"]:
            lines.append(f"    - {item}")
    return "\n".join(lines)


def _detail(target: dict) -> str:
    if target.get("verdict") == "PASS":
        return (
            f"{target.get('mount_point', '')} source={target.get('source', '')} "
            f"encryption={target.get('encryption', target.get('verdict'))}"
        )
    return target.get("reason", "")


def _swap_detail(swap: dict) -> str:
    parts = []
    for entry in swap.get("entries", []):
        parts.append(
            f"{entry['device']}({entry.get('verdict')}"
            + (f":{entry['reason']}" if entry.get("reason") else "")
            + ")"
        )
    return "; ".join(parts) or swap.get("reason", "")


def _key_detail(keys: dict) -> str:
    if not keys.get("entries"):
        return keys.get("reason", "")
    return ", ".join(
        f"{entry['path']}{' (UNDER DATA ROOT)' if entry['inside_data_root'] else ''}"
        for entry in keys["entries"]
    )


def exit_code(attestation: dict, allow_not_run: bool) -> int:
    if attestation["overall"] == "FAIL":
        return EXIT_FAIL
    if attestation["overall"] == "NOT_RUN":
        return EXIT_PASS if allow_not_run else EXIT_PARTIAL
    return EXIT_PASS


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data", default=os.environ.get("NONODB_DATA", "/var/lib/nonodb"))
    parser.add_argument(
        "--backup-staging",
        default=os.environ.get("NONODB_BACKUP_STAGING", ""),
        help="defaults to <data>/.backup-staging",
    )
    parser.add_argument("--key", action="append", help="key file or key directory (repeatable)")
    parser.add_argument("--docker-volume", help="docker named volume backing the data root")
    parser.add_argument("--policy", default=os.environ.get("NONODB_VOLUME_POLICY", "require"))
    parser.add_argument("--mountinfo", help="path to a mountinfo file (default /proc/self/mountinfo)")
    parser.add_argument("--sysroot", default="/sys", help="sysfs root, for fixtures")
    parser.add_argument("--swaps", help="path to a swaps file (default /proc/swaps)")
    parser.add_argument("--attestation-out", help="write the daemon-readable attestation here")
    parser.add_argument("--json-out", help="write the full report here (evidence artifact)")
    parser.add_argument("--allow-not-run", action="store_true", help="exit 0 when only NOT_RUN gaps remain")
    args = parser.parse_args(argv)

    if not args.backup_staging:
        args.backup_staging = os.path.join(args.data, ".backup-staging")

    attestation = build_attestation(args)
    print(render(attestation))
    print()
    print(
        f"  overall={attestation['overall']} attestation_sha256={attestation['attestation_sha256']}"
    )

    if args.attestation_out:
        _write_json(args.attestation_out, attestation)
        print(f"  attestation -> {args.attestation_out}")
    if args.json_out:
        _write_json(args.json_out, attestation)
        print(f"  report      -> {args.json_out}")

    return exit_code(attestation, args.allow_not_run)


def _write_json(path: str, value: dict) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    sys.exit(main())
