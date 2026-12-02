#!/usr/bin/env bash
set -euo pipefail
proof=/usr/share/native-tooling-proof
test ! -e "$proof"
mkdir "$proof"
phase=setup
snapshot() {
  local task_phase=$1 task_spec task_name task_path task_real
  mkdir "$proof/$task_phase"
  for task_name in cpu.max memory.max memory.swap.max pids.max cpu.stat memory.current memory.peak memory.events io.stat; do
    cat "/sys/fs/cgroup/$task_name" > "$proof/$task_phase/cgroup-$task_name" || return
  done
  dpkg-query -W -f='${binary:Package}\t${Version}\t${db:Status-Abbrev}\n' > "$proof/$task_phase/packages-raw.tsv" || return
  awk '$3=="ii" {print $1 "\t" $2}' "$proof/$task_phase/packages-raw.tsv" | sort > "$proof/$task_phase/packages.tsv" || return
  find -L "$JAVA_HOME" -type f -print0 | sort -z | xargs -0 sha256sum > "$proof/$task_phase/jdk-files.sha256" || return
  find "$JAVA_HOME" -type l -printf '%p\t%l\n' | sort > "$proof/$task_phase/jdk-links.tsv" || return
  for task_spec in libc:/lib/x86_64-linux-gnu/libc.so.6 libstdcxx:/usr/lib/x86_64-linux-gnu/libstdc++.so.6 loader:/lib64/ld-linux-x86-64.so.2 libgcc:/lib/x86_64-linux-gnu/libgcc_s.so.1 libm:/lib/x86_64-linux-gnu/libm.so.6 libdl:/lib/x86_64-linux-gnu/libdl.so.2 libpthread:/lib/x86_64-linux-gnu/libpthread.so.0; do
    task_name=${task_spec%%:*}; task_path=${task_spec#*:}
    task_real=$(readlink -f "$task_path") || return
    printf '%s\t%s\n' "$task_name" "$task_real" >> "$proof/$task_phase/runtime-paths.tsv"
    sha256sum "$task_real" >> "$proof/$task_phase/runtime-files.sha256" || return
    readelf -h -V "$task_real" > "$proof/$task_phase/$task_name.elf" 2>&1 || return
  done
}
finish() {
  local task_status=$?
  trap - EXIT
  set +e
  if [ ! -d "$proof/after" ]; then snapshot after; printf '%s\n' "$?" > "$proof/after-snapshot.status"; fi
  printf '%s\n' "$task_status" > "$proof/recipe-exit.status"
  printf '%s\n' "$phase" > "$proof/last-phase.txt"
  exit "$task_status"
}
trap finish EXIT
cp /task-native-tooling/prepare.sh /task-native-tooling/invariants.py "$proof/"
cp /etc/os-release "$proof/os-release"
dpkg --print-architecture > "$proof/architecture"
test "$(cat "$proof/architecture")" = amd64
phase=before
snapshot before
phase=apt-preferences
awk -F '\t' '
  NF != 2 || $1 !~ /^[a-z0-9][a-z0-9+.-]*(:[a-z0-9][a-z0-9-]*)?$/ ||
    $2 !~ /^[0-9][A-Za-z0-9.+:~_-]*$/ || seen[$1]++ { exit 1 }
  { printf "Package: %s\nPin: version %s\nPin-Priority: 1001\n\n", $1, $2 }
  END { if (NR == 0) exit 1 }
' "$proof/before/packages.tsv" > "$proof/installed-versions.pref"
printf 'Package: *\nPin: release a=noble\nPin-Priority: 990\n\n' >> "$proof/installed-versions.pref"
task_apt_options=(-o "Dir::Etc::preferences=$proof/installed-versions.pref")
phase=apt-update
apt-get update > "$proof/apt-update.log" 2>&1
phase=apt-plan
apt-cache "${task_apt_options[@]}" policy python3 time > "$proof/apt-policy.log" 2>&1
apt-get "${task_apt_options[@]}" --simulate install --no-install-recommends --no-upgrade -y python3 time > "$proof/apt-plan.log" 2>&1
if grep -Eq '^(Remv|Purg) |^Inst [^ ]+ \[' "$proof/apt-plan.log"; then
  printf '%s\n' 'APT plan changes an installed package' > "$proof/plan-rejected.txt"
  exit 40
fi
phase=apt-install
DEBIAN_FRONTEND=noninteractive apt-get "${task_apt_options[@]}" install --no-install-recommends --no-upgrade -y python3 time > "$proof/apt-install.log" 2>&1
phase=after
snapshot after
phase=tools
task_lookup=0
for task_tool in bash sh env timeout mkdir cp cat sha256sum cut sed dirname basename date find sort xargs readlink grep awk dpkg-query apt-get python3 java javac mvn jfr readelf /usr/bin/time; do
  printf '\n@@TOOL %s\n' "$task_tool" >> "$proof/tool-lookups.log"
  if ! command -v "$task_tool" >> "$proof/tool-lookups.log" 2>&1; then task_lookup=1; fi
done
printf '%s\n' "$task_lookup" > "$proof/tool-lookups.status"
for task_tool in python3 /usr/bin/time java javac mvn jfr readelf bash; do
  task_label=$(basename "$task_tool")
  task_status=0
  case "$task_tool" in
    java|javac|mvn) "$task_tool" -version > "$proof/$task_label.version" 2>&1 || task_status=$? ;;
    *) "$task_tool" --version > "$proof/$task_label.version" 2>&1 || task_status=$? ;;
  esac
  printf '%s\n' "$task_status" > "$proof/$task_label.version-status"
done
phase=invariants
python3 /task-native-tooling/invariants.py "$proof"
phase=public-cache-cleanup
rm -rf /var/lib/apt/lists/* /var/cache/apt/archives/*.deb
phase=complete
