#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Both containers use a private loopback. The benchmarks create the bench database themselves.
image=clickhouse/clickhouse-server:26.8.67.13
tools=ubuntu:24.04
docker=${DOCKER_CLI:-docker}
jdk=${JAVA_HOME:-$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")}
out=${RESULTS_DIR:-"target/jmh-$(date -u +%Y%m%dT%H%M%SZ)"}
mkdir -p "$(dirname "$out")"
mkdir "$out"
out=$(realpath "$out")
echo "Saving results in $out"
mkdir "$out/lib"
test -x "$jdk/bin/javac"
"$docker" info --format '{{.OperatingSystem}} {{.KernelVersion}} {{.ServerVersion}}' > "$out/engine.txt"
git rev-parse HEAD > "$out/revision.txt"
"$jdk/bin/java" -version 2> "$out/java.txt"

sbt 'export benchmarks/Jmh/fullClasspathAsJars; export clientBenchmarks/Jmh/fullClasspathAsJars' > "$out/build.log" 2>&1 || { tail -20 "$out/build.log"; exit 1; }
python3 - "$out" <<'PY'
from pathlib import Path
import os, shutil, sys
out = Path(sys.argv[1])
lines = (out / "build.log").read_text().splitlines()
jars = {item for s in lines if s.startswith("List(") and s.endswith(")") for item in s[5:-1].split(", ")}
roots = {"OUT": Path("target/out"), "CSR_CACHE": Path(os.getenv("COURSIER_CACHE", Path.home()/".cache/coursier/v1")),
         "SBT_BOOT": Path.home()/".sbt/boot"}
for item in sorted(jars):
    for key, root in roots.items():
        item = item.replace("$" + "{" + key + "}", str(root))
    jar = Path(item.split(">sha256-",1)[0])
    dest = out / "lib" / jar.name
    if dest.exists() and dest.read_bytes() != jar.read_bytes():
        raise SystemExit(f"Conflicting jars named {jar.name}")
    shutil.copyfile(jar, dest)
PY
(cd "$out/lib" && sha256sum *.jar) > "$out/jars.sha256"
db=
worker=
cleanup() {
  if [[ -n "$worker" ]]; then "$docker" stop -t 2 "$worker" >/dev/null || true; fi
  if [[ -n "$db" ]]; then "$docker" stop -t 20 "$db" >/dev/null || true; fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM
printf '%s\n' '<clickhouse><profiles><default><async_insert>0</async_insert></default></profiles></clickhouse>' \
  > "$out/sync-inserts.xml"
db=$("$docker" run --rm -d --network none --cpuset-cpus "${DB_CPUS:-16-23}" --ulimit nofile=262144:262144 \
  -v "$out/sync-inserts.xml:/etc/clickhouse-server/users.d/sync-inserts.xml:ro" \
  -e CLICKHOUSE_SKIP_USER_SETUP=1 "$image" | tr -d '\r')
worker=$("$docker" run --rm -d --network "container:$db" --cpuset-cpus "${JVM_CPUS:-0-15}" \
  --entrypoint /bin/sleep "$tools" infinity | tr -d '\r')
run() { "$docker" exec "$worker" "$@"; }
tar -C "$jdk" -cf - . | "$docker" cp - "$worker:/opt/"
tar -C "$out" -cf - lib | "$docker" cp - "$worker:/opt/"
for _ in $(seq 60); do
  "$docker" exec "$db" clickhouse-client --query 'SELECT 1' >/dev/null 2>&1 && break
  sleep 1
done
"$docker" exec "$db" clickhouse-client --query 'SELECT version()' > "$out/clickhouse.txt"
test "$("$docker" exec "$db" clickhouse-client --query "SELECT toUInt8(getSetting('async_insert'))" | tr -d '\r')" = 0
for id in "$db" "$worker"; do
  "$docker" exec "$id" sh -c 'readlink /proc/self/ns/net; grep Cpus_allowed_list /proc/self/status; cat /proc/net/dev'
done > "$out/network.txt"
test "$("$docker" exec "$db" readlink /proc/self/ns/net)" = "$(run readlink /proc/self/ns/net)"
test "$("$docker" inspect --format '{{.HostConfig.NetworkMode}}' "$db" | tr -d '\r')" = none
flags=(-t 1 -f 3 -foe true -jvmArgs '-Xms1g -Xmx1g -XX:+UseG1GC -XX:ActiveProcessorCount=16')
short=(-wi 3 -w 1s -i 5 -r 1s)
long=(-wi 5 -w 2s -i 5 -r 2s)
if [[ ${SMOKE:-0} == 1 ]]; then
  flags=(-t 1 -f 1 -foe true -jvmArgs '-Xms1g -Xmx1g')
  short=(-wi 1 -w 500ms -i 1 -r 500ms)
fi
measure() {
  local name=$1 pattern=$2
  shift 2
  echo "$(date -u +%FT%TZ) $name"
  run /opt/bin/java -cp '/opt/lib/*' org.openjdk.jmh.Main "${flags[@]}" "$@" -rf json -rff "/tmp/$name.json" "$pattern" \
    > "$out/$name.log" 2>&1 || { tail -40 "$out/$name.log"; exit 1; }
  run cat "/tmp/$name.json" > "$out/$name.json"
  python3 -c 'import json,sys; rows=json.load(open(sys.argv[1])); assert rows; print(len(rows), "results")' "$out/$name.json"
}
if [[ ${SMOKE:-0} == 1 ]]; then
  measure smoke "${ONLY:-EventCodecBenchmark[.]|ClientBenchmark[.]|InsertBenchmark[.]}" "${short[@]}" -prof gc
  exit
fi
for suite in ${SUITES:-EventCodec Client Insert}; do
  timing=("${short[@]}")
  if [[ $suite != EventCodec ]]; then timing=("${long[@]}"); fi
  measure "$suite" "^clickhouse4s[.]benchmarks[.]${suite}Benchmark[.]" "${timing[@]}" -prof gc
done
