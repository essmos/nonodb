#!/usr/bin/env python3
"""Tests for `scripts/volume_lifecycle_check.py` (T16a).

Every case runs off-host: mountinfo, sysfs and `/proc/swaps` are fixtures, so the
verdict logic is exercised on a developer machine that has no LUKS/ZFS volume.
The real-host drill is documented in `docs/volume-lifecycle.md` and is
recorded as NOT_RUN until it is run on an encrypted host.

Run:    python3 scripts/volume_lifecycle_check_test.py
"""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import volume_lifecycle_check as check  # noqa: E402

ROOT_MOUNT = "489 298 0:54 / / rw,relatime shared:238 master:209 - zfs data/subvol-0 rw\n"


def build_fixtures(root: Path, *, crypt: bool = True) -> None:
    """sysfs with dm-7 (data, dm-crypt) / dm-3 (plain) / dm-4 (swap, dm-crypt)."""
    sysroot = root / "sys"
    for name, uuid in (
        ("dm-7", "CRYPT-LUKS2-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n"),
        ("dm-4", "CRYPT-LUKS2-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n"),
    ):
        device = sysroot / "devices/virtual/block" / name
        (device / "dm").mkdir(parents=True, exist_ok=True)
        (device / "dm/uuid").write_text(uuid)
        (device / "dm/name").write_text("nonodb-crypt\n" if name == "dm-7" else "swap-crypt\n")
    plain = sysroot / "devices/virtual/block/dm-3"
    plain.mkdir(parents=True, exist_ok=True)
    (sysroot / "dev/block").mkdir(parents=True, exist_ok=True)
    (sysroot / "class/block").mkdir(parents=True, exist_ok=True)
    mappings = {
        "253:7": sysroot / "devices/virtual/block/dm-7",
        "253:3": plain,
        "253:4": sysroot / "devices/virtual/block/dm-4",
    }
    for major_minor, device in mappings.items():
        (sysroot / "dev/block" / major_minor).symlink_to(device)
    for name, device in (("dm-3", plain), ("dm-4", sysroot / "devices/virtual/block/dm-4")):
        (sysroot / "class/block" / name).symlink_to(device)
        dev_file = device / "dev"
        dev_file.write_text({"dm-3": "253:3\n", "dm-4": "253:4\n"}[name])


def mountinfo_lines(data_root: Path, staging: Path, *, crypt: bool = True) -> str:
    device, source = ("253:7", "/dev/mapper/nonodb-crypt") if crypt else ("8:1", "/dev/sda1")
    return (
        ROOT_MOUNT
        + f"490 489 {device} / {data_root} rw,relatime - ext4 {source} rw\n"
        + f"491 489 {device} {staging} rw,relatime - ext4 {source} rw\n"
        + "492 489 8:1 / /var/lib/plain rw,relatime - ext4 /dev/sda1 rw\n"
    )


SWAPS_ENCRYPTED = "Filename Type Size Used Priority\n/dev/dm-4 partition 1048572 0 -2\n/dev/zram0 partition 1048572 0 100\n"
SWAPS_PLAIN = "Filename Type Size Used Priority\n/dev/dm-3 partition 1048572 0 -2\n"
SWAPS_FILE = "Filename Type Size Used Priority\n/swapfile file 1048572 0 -2\n"
SWAPS_VIRTUAL = "Filename Type Size Used Priority\nnone virtual 2097144 954688 0\n"


class Case(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.data = self.root / "data"
        self.data.mkdir()
        self.staging = self.data / ".backup-staging"
        self.staging.mkdir()
        self.keys = self.root / "keys"
        self.keys.mkdir()
        build_fixtures(self.root)
        self.sysroot = self.root / "sys"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def run_check(self, *, crypt: bool = True, swaps: str = SWAPS_ENCRYPTED, keys: list[str] | None = None) -> dict:
        mountinfo = self.root / "mountinfo"
        mountinfo.write_text(mountinfo_lines(self.data, self.staging, crypt=crypt))
        swaps_file = self.root / "swaps"
        swaps_file.write_text(swaps)
        argv = [
            "--data",
            str(self.data),
            "--backup-staging",
            str(self.staging),
            "--key",
            str(self.keys / "volume.key"),
            "--mountinfo",
            str(mountinfo),
            "--swaps",
            str(swaps_file),
            "--sysroot",
            str(self.sysroot),
            "--json-out",
            str(self.root / "report.json"),
        ]
        for key in keys or []:
            argv += ["--key", key]
        code = check.main(argv)
        self.assertIn(code, (0, 1, 3), "unexpected exit code")
        report = json.loads((self.root / "report.json").read_text())
        report["_exit"] = code
        return report

    # -- PASS ------------------------------------------------------------
    def test_encrypted_host_passes(self) -> None:
        report = self.run_check()
        self.assertEqual(report["overall"], "PASS", check.render(report))
        self.assertEqual(report["_exit"], 0)
        self.assertEqual(report["targets"]["data_root"]["encryption"], "dm-crypt")
        self.assertEqual(report["targets"]["data_root"]["device"], "nonodb-crypt")
        self.assertEqual(report["targets"]["swap"]["verdict"], "PASS")
        self.assertEqual(report["targets"]["backup_staging"]["verdict"], "PASS")
        self.assertEqual(report["unlock"]["state"], "unlocked")
        self.assertEqual(report["schema"], check.SCHEMA)

    # -- FAIL ------------------------------------------------------------
    def test_plain_ext4_data_root_fails_with_the_device_named(self) -> None:
        report = self.run_check(crypt=False)
        self.assertEqual(report["overall"], "FAIL")
        self.assertEqual(report["_exit"], 1)
        self.assertEqual(report["targets"]["data_root"]["verdict"], "FAIL")
        self.assertIn("/dev/sda1", report["targets"]["data_root"]["reason"])
        # The root exists, so the volume is mounted — but its encryption is not
        # proven, which is NOT_RUN, never PASS.
        self.assertEqual(report["unlock"]["verdict"], "NOT_RUN")

    def test_key_under_data_root_fails(self) -> None:
        report = self.run_check(keys=[str(self.data / "backup-keys/identity.txt")])
        self.assertEqual(report["overall"], "FAIL")
        self.assertEqual(report["key_paths"]["verdict"], "FAIL")
        self.assertTrue(report["key_paths"]["entries"][-1]["inside_data_root"])

    def test_plain_swap_device_fails(self) -> None:
        report = self.run_check(swaps=SWAPS_PLAIN)
        self.assertEqual(report["targets"]["swap"]["verdict"], "FAIL")
        self.assertEqual(report["overall"], "FAIL")

    # -- NOT_RUN ---------------------------------------------------------
    def test_swap_file_is_not_run_never_pass(self) -> None:
        report = self.run_check(swaps=SWAPS_FILE)
        self.assertEqual(report["targets"]["swap"]["verdict"], "NOT_RUN")
        self.assertEqual(report["overall"], "NOT_RUN")
        self.assertEqual(report["_exit"], 3)

    def test_container_virtual_swap_is_not_run(self) -> None:
        report = self.run_check(swaps=SWAPS_VIRTUAL)
        self.assertEqual(report["targets"]["swap"]["verdict"], "NOT_RUN")

    def test_allow_not_run_flag(self) -> None:
        mountinfo = self.root / "mountinfo"
        mountinfo.write_text(mountinfo_lines(self.data, self.staging))
        swaps = self.root / "swaps"
        swaps.write_text(SWAPS_FILE)
        code = check.main(
            [
                "--data",
                str(self.data),
                "--backup-staging",
                str(self.staging),
                "--key",
                str(self.keys / "volume.key"),
                "--mountinfo",
                str(mountinfo),
                "--swaps",
                str(swaps),
                "--sysroot",
                str(self.sysroot),
                "--allow-not-run",
            ]
        )
        self.assertEqual(code, 0)

    def test_missing_data_root_is_a_locked_volume(self) -> None:
        missing = self.root / "not-mounted"
        mountinfo = self.root / "mountinfo"
        mountinfo.write_text(mountinfo_lines(missing, missing / ".backup-staging"))
        report_path = self.root / "report.json"
        check.main(
            [
                "--data",
                str(missing),
                "--backup-staging",
                str(missing / ".backup-staging"),
                "--key",
                str(self.keys / "volume.key"),
                "--mountinfo",
                str(mountinfo),
                "--swaps",
                str(self.root / "swaps"),
                "--sysroot",
                str(self.sysroot),
                "--json-out",
                str(report_path),
            ]
        )
        report = json.loads(report_path.read_text())
        self.assertEqual(report["unlock"]["state"], "missing")
        self.assertEqual(report["overall"], "FAIL")

    def test_docker_volume_is_skipped_when_not_given(self) -> None:
        report = self.run_check()
        self.assertEqual(report["targets"]["docker_volume"]["verdict"], "SKIP")
        self.assertIn("--docker-volume", report["targets"]["docker_volume"]["reason"])

    # -- contract with the daemon guard ---------------------------------
    def test_attestation_shape_matches_the_daemon_guard(self) -> None:
        mountinfo = self.root / "mountinfo"
        mountinfo.write_text(mountinfo_lines(self.data, self.staging))
        swaps = self.root / "swaps"
        swaps.write_text(SWAPS_ENCRYPTED)
        attestation_path = self.root / "attestation.json"
        check.main(
            [
                "--data",
                str(self.data),
                "--backup-staging",
                str(self.staging),
                "--key",
                str(self.keys / "volume.key"),
                "--mountinfo",
                str(mountinfo),
                "--swaps",
                str(swaps),
                "--sysroot",
                str(self.sysroot),
                "--attestation-out",
                str(attestation_path),
            ]
        )
        attestation = json.loads(attestation_path.read_text())
        # Fields read by nonodb-daemon/src/volume.rs::validate_attestation.
        self.assertEqual(attestation["schema"], "nonodb.volume-attestation/1")
        self.assertIsInstance(attestation["generated_at_unix"], int)
        self.assertEqual(attestation["data_root"], str(self.data))
        self.assertEqual(attestation["unlock"]["state"], "unlocked")
        self.assertEqual(attestation["overall"], "PASS")
        for target in check.TARGETS:
            self.assertIn(target, attestation["targets"])
        self.assertEqual(attestation["targets"]["data_root"]["verdict"], "PASS")
        # The record must say what was NOT executed instead of implying it ran.
        self.assertTrue(attestation["not_run"])
        self.assertEqual(attestation["drill"]["state"], "NOT_RUN")
        self.assertEqual(len(attestation["attestation_sha256"]), 64)


class MountParsing(unittest.TestCase):
    def test_component_wise_prefix(self) -> None:
        mounts = check.parse_mountinfo(mountinfo_lines(Path("/var/lib/nonodb"), Path("/var/lib/nonodb/x")))
        self.assertEqual(check.mount_for(mounts, "/var/lib/nonodb/default").mount_point, "/var/lib/nonodb")
        self.assertEqual(check.mount_for(mounts, "/var/lib/nonodb-old/x").mount_point, "/")

    def test_escaped_space(self) -> None:
        mounts = check.parse_mountinfo("1 0 8:1 / /mnt/with\\040space rw - ext4 /dev/sda1 rw")
        self.assertEqual(mounts[0].mount_point, "/mnt/with space")

    def test_key_under_data_root_is_lexical(self) -> None:
        self.assertTrue(check.is_under("/var/lib/nonodb/keys/k", "/var/lib/nonodb"))
        self.assertFalse(check.is_under("/var/lib/nonodb-keys/k", "/var/lib/nonodb"))
        self.assertFalse(check.is_under("/etc/nonodb/k", "/var/lib/nonodb"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
