# Exact tooling-image preparation

The manual `Prepare exact native tooling image` workflow prepares Python3 and GNU
time in one immutable Maven runtime. It runs no DuckDB engine build, JNI correctness
smoke or benchmark, and changes no server dependency/default deployment.

The base is `docker.io/library/maven@sha256:a972570be789ee5c9fa23446a8914ac7327560b5c022f662cfa9452aef829f18`.
Its actual Linux/amd64 config must equal
`sha256:78c15bf72c16a84af6729cde60a2dae707c937a5276cab76592fcfc1e5d3024a`.
A different config, architecture, repository digest or tag fails without fallback.
The cached exact image lacks Python3 and `/usr/bin/time`; its stock-only identity
probe does not establish correctness for rebuilt libraries.

## Docker storage contract

Preparation run `46777513513` stopped before creating any container: Docker 29's
containerd image store reported the pinned OCI index digest as `image inspect.Id`,
where the classic store reports the image config digest. The immutable reference,
platform and config pins remain unchanged. The distinction follows the
[containerd inspect implementation](https://github.com/moby/moby/blob/master/daemon/containerd/image_inspect.go).

Before any image pull/create, this dedicated GitHub-hosted job runs
`tools/ci/native-tooling/classic-store.py`. It requires `GITHUB_ACTIONS=true`,
`RUNNER_ENVIRONMENT=github-hosted`, Linux, a non-root caller, the default Docker
context/socket, a rootful daemon, and no existing running or stopped containers.
It preserves daemon settings except `features.containerd-snapshotter=false`,
restarts only that ephemeral runner's empty daemon when needed, then requires
actual `overlay2` with no containerd driver declaration. No containers, images or
volumes are pruned or deleted. Raw daemon config and proxy values are not retained;
selected before/after backend fields, config hashes and command statuses are in
the separate `native-backend-<run>-<attempt>` artifact. The existing flat
`native-tooling-image-<run>-<attempt>` artifact layout stays unchanged.

Future exact-image smoke/screen replay jobs must establish the same backend
contract **before** pulling or loading the retained image, then retain their own
backend proof and existing strict image/config/layer checks. Do not execute this
setup helper on a workstation or self-hosted runner. Docker documents the feature
and storage separation in its [image store guide](https://docs.docker.com/engine/storage/containerd/).

A new named preparation container uses two CPUs, 2GiB/no-swap and 256 processes,
with no host credential/cache mounts or privileged daemon. The Maven entrypoint is
bypassed only during preparation. Only the two reviewed public recipe files are
copied into the container. APT explicitly requests `python3 time` and their new
required dependencies, with `--no-upgrade` and no unrelated package list.

Before installation, a retained APT simulation rejects removals and changes to
installed packages. The exact preinstalled inventory generates a retained
`installed-versions.pref`, giving each installed binary package/version priority
1001. Policy, simulation and installation all use this command-scoped preferences
file; system preference files and package hold/manual state are not modified.
After those exact records, one generic priority-990 preference selects archive
`a=noble` (Ubuntu 24.04 base) for new tooling where available. This archive selector
does not match `noble-updates` or `noble-security` merely because their codename is
also noble. The preference is not a hard exclusion of other new-package origins;
the actual selected versions remain in the retained policy and installation plan.
The higher-priority installed-version records continue to protect every old package.
This prevents incidental dependency upgrades such as the refused `libexpat1`
change in run `46780393115`. Solver failure remains a failure when the requested
tools cannot coexist with those versions. See [APT preferences](https://manpages.debian.org/trixie/apt/apt_preferences.5.en.html).
After installation every prior binary package version must
remain identical and the added package set must match the plan. Entire JDK file
bytes/symlink targets and all seven native roles (libc, libstdc++, loader, libgcc,
libm, libdl and libpthread) require complete resolved-path/hash manifests and ELF
evidence before and after preparation. Their bytes and paths must remain identical.
Actual tool versions, APT transaction/policy logs, complete package inventories,
before/after cgroup resource frames and runtime manifests survive failures. An
install exit zero alone cannot produce an image success.

Package execution lives inside the exact recorded task container. On timeout the
controller stops that container, escalates to killing it if necessary and verifies
its stopped state; killing only a Docker client is insufficient. Only a stopped
exit-zero/no-OOM container with verified invariants may be committed. The resulting
image must restore the base Entrypoint/Cmd and retain identical Env/User/WorkingDir;
the preparation recipe cannot become the default runtime command.

The controller exports `native-tooling-image.docker.tar` using `docker image save`.
This is a **Docker image archive**, not an OCI archive. It verifies the original
archive SHA/size, safe unique regular-file/directory outer paths, one image manifest,
exact config bytes and every uncompressed layer diff ID. Archive identity, image config/layers and
full preparation proof are retained together.

A shared 22-minute work allowance clamps setup, package execution, commit and export
waits within a 25-minute step. The 35-minute job also includes setup, finalization and
upload. Always-run cleanup captures/removes only the recorded task container and
seals partial output. Commit/export client waits are bounded separately; after hard
daemon/runner termination retention is best effort. No running package/native work
may be treated as a successful preparation.

A later smoke/screen continuation must load the exact retained archive after SHA
verification, inspect the same config/layers and launch that exact ID with pulling
disabled. All three complete native correctness/signed-extension/upstream/cancel
gates and common actual mapped runtime identities must pass there before JAR
performance ranking. This workflow itself establishes no such correctness or speed
claim. Mutable tags, a fresh package resolution or a rebuilt tooling image cannot
substitute for the retained image in that later comparison.
