# Volume and key lifecycle

This page is the evidence and the operating procedure for **volume and key
lifecycle**, one of the sub-items of
[Encryption at rest](encryption-at-rest.md#checklist). It covers exactly three
things and nothing else:

1. the data root, the Docker volume, swap and the backup staging directory are on
   encrypted storage — **checked on the real host**, not inferred from config;
2. the volume unlocks **before** the daemon starts, and a failed unlock stops the
   start and names the cause — never a half-decrypted store;
3. volume key paths are never under `data/`.

Vault and sharding are **not** part of this page. T16a does not implement
encryption, does not change `ShardedOptions::validate`, and does not change any
refusal; it only proves that the data root, volume, swap, and backup staging are
on encrypted storage. The vault contract is [Vault collections](vault.md) and
the sharded-vault surface is in the
[sharding contract](internal/sharding-backend-contract.md).

## What is delivered

| Piece | File | What it does |
|---|---|---|
| Host check | `scripts/volume_lifecycle_check.py` | Inspects mountinfo, `/sys/dev/block`, `zfs get`, `/proc/swaps` and `docker volume inspect`; writes a JSON attestation; exit `0` PASS / `1` FAIL / `3` NOT_RUN |
| Host check tests | `scripts/volume_lifecycle_check_test.py` | 13 fixture-based tests of the verdict logic (no encrypted host needed) |
| Startup guard | `nonodb-daemon/src/volume.rs` | First thing `run_async` does, before any directory is created; typed faults, exit code `78` |
| Guard tests | `nonodb-daemon/src/volume.rs` (unit) + `nonodb-daemon/tests/volume_guard_startup.rs` | 10 unit + 8 process-level tests |
| Unit/compose wiring | `deploy/nonodb.service`, `deploy/docker-compose.yml` | `RequiresMountsFor`, `NONODB_VOLUME_POLICY=require` |
| Operator docs | this page, `docs/encryption-at-rest.md`, `docs/operations.md` | Procedure, codes, limits |

## The check

Run this **on the host that owns the volume**, as root, before starting the
daemon:

```bash
sudo python3 scripts/volume_lifecycle_check.py \
    --data /var/lib/nonodb \
    --backup-staging /var/lib/nonodb/.backup-staging \
    --key /etc/nonodb/volume.key \
    --key /etc/nonodb/backup-identity.txt \
    --docker-volume nonodb-data \
    --attestation-out /var/lib/nonodb/volume-attestation.json \
    --json-out /var/log/nonodb/volume-check.json
```

Every target is reported as `PASS`, `FAIL`, `NOT_RUN` or `SKIP`:

| Verdict | Meaning |
|---|---|
| `PASS` | proven from the kernel view (dm-crypt uuid) or from `zfs get encryption,keystatus` returning an encrypted dataset with the key loaded |
| `FAIL` | proven unsafe — a plain block device, an unencrypted dataset, a locked dataset, a swap partition on a plain disk, or a key path under the data root |
| `NOT_RUN` | **not proven**: the view cannot see the backing device (ZFS without the `zfs` CLI, overlay/tmpfs, a container view), or swap is a file/zswap/`none virtual`. Never treated as a pass |
| `SKIP` | not applicable to this deployment — no `--docker-volume` given, or no `--key` given |

Rules the check enforces:

- **Component-wise mount matching** — `/var/lib/nonodb-old` never matches
  `/var/lib/nonodb`.
- **dm-crypt is resolved through sysfs**, including stacked devices
  (`slaves/` recursion, depth 4).
- **ZFS native encryption is proven only by `zfs get`** (`encryption` not `off`/
  `-`, `keystatus=available`). Without the `zfs` CLI the target is `NOT_RUN`,
  never `PASS`.
- **The unlock state is a separate verdict**: the data root must exist, and when
  it is missing the report says `unlock.state = "missing"` and
  `unlock.verdict = "FAIL"` — that is the "volume not unlocked" case.
- **Swap**: zram passes (never reaches a disk), a dm-crypt swap device passes, a
  plain partition `FAIL`s, a swap file and a container's `none virtual` row are
  `NOT_RUN`.
- **Key paths** are compared lexically (no filesystem access), so a key path
  under a data root that does not exist yet is still caught.

## The startup guard

`NONODB_VOLUME_POLICY` selects the behaviour:

| Value | Behaviour |
|---|---|
| `require` | any fault refuses the start: **exit code 78**, every cause named on stderr, nothing created |
| `warn` (default) | the same checks run and every fault is logged with its code, then the daemon starts |
| `off` | checks skipped, one warning logged. Development only |

Production units set `require` (`deploy/nonodb.service`,
`deploy/docker-compose.yml`). `warn` is the default so that a developer host and
the test suite are not forced to fake an encrypted disk — it never reports PASS
and it never silently ignores a fault.

Related variables:

| Variable | Default | Meaning |
|---|---|---|
| `NONODB_VOLUME_POLICY` | `warn` | `require`, `warn`, `off` |
| `NONODB_VOLUME_ATTESTATION` | unset | Path to the attestation written by the check; when set it is required evidence |
| `NONODB_VOLUME_ATTESTATION_MAX_AGE_SECS` | `86400` | An older attestation is refused (`volume_attestation_stale`) |
| `NONODB_VOLUME_KEY_FILE` | unset | Volume key path, checked against the data root |

Fault codes (stable, also used by the tests):

`invalid_volume_policy`, `key_inside_data_volume`, `data_root_unmounted`,
`volume_unencrypted`, `volume_encryption_unverified`, `swap_unencrypted`,
`swap_unverified`, `volume_attestation_missing`, `volume_attestation_invalid`,
`volume_attestation_failed`, `volume_attestation_stale`,
`volume_attestation_mismatch`, `volume_not_unlocked`.

The guard runs **before** `node_state::open` and before `Databases::open`, so a
refusal leaves no `data.mdb`, no `default/`, no socket and no backups metadata.
The integration test asserts exactly that (`store_artifacts` is empty).

### Attestation

An attestation is accepted only when **all** of these hold: schema
`nonodb.volume-attestation/1`, `data_root` equal to this daemon's data root,
`generated_at_unix` within `NONODB_VOLUME_ATTESTATION_MAX_AGE_SECS`,
`unlock.state == "unlocked"`, and `data_root`, `backup_staging`, `swap` all
`PASS` (`docker_volume` may be `SKIP`, but `FAIL`/`NOT_RUN` refuses). A
`NOT_RUN` in the attestation is a refusal, not a pass: that is the point of
writing `NOT_RUN` instead of `PASS`.

The attestation is host evidence for the mechanisms the kernel does not expose
(ZFS key status, cloud volumes, a Docker named volume seen from inside the
container). It is **not** a substitute for the check having run: it is only ever
produced by `scripts/volume_lifecycle_check.py`, and it records the checker's own
sha256 and the host's machine-id hash.

## Boot-time unlock

```ini
# /etc/crypttab
nonodb-crypt  /dev/disk/by-uuid/<uuid>  none  luks

# /etc/fstab
/dev/mapper/nonodb-crypt  /var/lib/nonodb  ext4  defaults,nofail,x-systemd.device-timeout=30  0 2
```

`deploy/nonodb.service` now orders on the mount (`RequiresMountsFor`) and can run
the check as a precondition:

```ini
RequiresMountsFor=/var/lib/nonodb
Environment=NONODB_VOLUME_POLICY=require
Environment=NONODB_VOLUME_ATTESTATION=/var/lib/nonodb/.volume-attestation.json
# Optional belt-and-braces when python3 is present on the host:
# ExecStartPre=/usr/bin/python3 /opt/nonodb/scripts/volume_lifecycle_check.py \
#   --data /var/lib/nonodb --attestation-out /var/lib/nonodb/.volume-attestation.json
```

Note the ordering that makes "a failed unlock stops the start" true in practice:
with `RequiresMountsFor`, a failed `cryptsetup` open means the mount unit fails,
the daemon unit is refused by systemd, and if the daemon starts anyway the guard
finds no data root (`data_root_unmounted`) or a `NOT_RUN`/`FAIL` attestation and
exits `78`. There is no path where the daemon opens LMDB on an unmounted or
half-unlocked volume.

## Evidence

Recorded `2026-12-12` on the development container (Linux, ZFS root
`data/subvol-100-disk-0`, no LUKS, no `zfs` CLI, `/proc/swaps` shows
`none virtual`).

| Artifact / command | Result |
|---|---|
| `cargo test -p nonodb-daemon --bin nonodb-daemon volume::` | **10 passed, 0 failed** |
| `cargo test -p nonodb-daemon --test volume_guard_startup` | **8 passed, 0 failed** (5 refusals with exit 78, 3 starts) |
| `python3 scripts/volume_lifecycle_check_test.py` | **13 tests, OK** |
| `python3 scripts/volume_lifecycle_check.py ... --docker-volume t16a-probe` (real `docker volume create`/`inspect`, volume removed afterwards) | `docker_volume=NOT_RUN` resolved from the real mountpoint on ZFS, `overall=NOT_RUN`, exit **3** — the branch runs, the host still cannot prove it |
| `python3 scripts/volume_lifecycle_check.py --data data/t16/t16a/check-target ...` | `overall=NOT_RUN`, exit **3** — see `docs/assets/volume-lifecycle/host-check-2026-12-12.json` |
| Same, with `NONODB_VOLUME_POLICY=require` and that attestation | daemon exit **78**, typed causes `volume_attestation_failed` (data_root/backup_staging/swap `NOT_RUN`) + 2× `volume_encryption_unverified` + `swap_unverified` (attestation artifact: `docs/assets/volume-lifecycle/host-attestation-2026-12-12.json`) |

The last row is a **real FAIL-EXPECTED-ERROR**: on this host the check does not
prove encryption, and the guarded daemon refuses to start. That is the correct
outcome for an unverified host, and it is not a PASS.

### NOT_RUN — the real encrypted-host drill

`NOT_RUN`, reason: **no encrypted host is available in this environment.** There
is no LUKS device, no `zfs` CLI, no host swap device and no Docker named volume
on an encrypted disk here, so the following cannot be executed and are **not
claimed**:

1. `cryptsetup luksFormat` + `cryptsetup open` + `mount`, then the check returning
   `overall=PASS` on all of `data_root`, `backup_staging` and `swap`.
2. A genuine **unlock failure**: reboot with a wrong passphrase (or `cryptsetup
   close`), observe the mount unit fail and the daemon refuse with
   `data_root_unmounted`, no `data.mdb` created.
3. Swap on a dedicated dm-crypt partition (`/dev/mapper/swap-crypt`) passing the
   swap verdict.
4. A Docker named volume whose `docker volume inspect` mountpoint is on
   `/dev/mapper/nonodb-crypt`, passing the `docker_volume` verdict.
5. `zfs get encryption,keystatus` returning `aes-256-gcm` / `available` for the
   data dataset, and `keystatus=unavailable` after `zfs unload-key` being a
   `FAIL`, not a pass.

### Real-host drill procedure (to be run where an encrypted host exists)

```bash
# 1. encrypted host, volume unlocked, daemon stopped
sudo python3 scripts/volume_lifecycle_check.py \
  --data /var/lib/nonodb --backup-staging /var/lib/nonodb/.backup-staging \
  --key /etc/nonodb/volume.key --docker-volume nonodb-data \
  --attestation-out /var/lib/nonodb/.volume-attestation.json \
  --json-out /tmp/t16a/attestation.json
echo "exit=$?"            # expect 0 and overall=PASS

# 2. guarded start with the real attestation
sudo systemctl start nonodb && nonodb-cli health

# 3. the failure half — lock the volume and try again
sudo systemctl stop nonodb && sudo cryptsetup close nonodb-crypt
sudo systemctl start nonodb; echo "exit=$?"   # expect a refused start
journalctl -u nonodb -n 20 | grep -o 'volume_[a-z_]*'   # expect data_root_unmounted
ls /var/lib/nonodb/default 2>/dev/null         # expect: nothing created
```

Copy the two JSON files into `docs/assets/volume-lifecycle/encrypted-host/` and replace the
`NOT_RUN` rows above with the real verdicts and numbers. Until then this page and
the checklist keep `NOT_RUN` — a fabricated PASS is worse than a recorded gap.

## Limits and deviations, stated plainly

- **The guard cannot prove encryption by itself.** For dm-crypt it reads
  `/sys/dev/block/<maj:min>/dm/uuid`; for every other mechanism it needs the host
  attestation. That is deliberate: guessing `PASS` from a mount source string
  would be the same class of mistake as trusting config.
- **Swap on a container view is `NOT_RUN`.** `/proc/swaps` in a container shows
  `none virtual`, which cannot be mapped to a device. Run the check in the host
  mount namespace (or on the host) to get a real verdict.
- **`NONODB_VOLUME_POLICY` defaults to `warn`.** The production units set
  `require`; a default of `require` would make every existing test and
  development run fail on an unencrypted disk. The default never reports PASS and
  never hides a fault.
- **The attestation is not a health check.** It is a point-in-time host
  observation with a freshness bound; it does not detect a volume that is
  re-locked after the start.
- **Backup staging is checked by path only.** It is a directory, not a mount, in
  the default layout, so its verdict follows the data root's mount. A staging
  directory moved to a different, unencrypted disk is caught because the mount for
  its own path is resolved separately.
- **Not covered here** (owned by other tasks): key management and rotation
  rehearsal (T16b), core-dump/log hygiene and the restore drill (T16c), vault
  tenant keys (T16), recovery/restore files under T24 (**not touched by this
  task**).
