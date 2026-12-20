#!/usr/bin/env bash
# Build and export executable artifacts from a repository's release manifest.
set -euo pipefail

# Keep raw spawn records out of job logs and exported Docker layers.
report_bazel_actions() {
    perl -MJSON::PP -MDigest::SHA=sha256_hex - "$1" <<'PERL'
use strict;
use warnings;
my $path = shift;
open my $file, '<:raw', $path or exit 1;
my $parser = JSON::PP->new->utf8;
my $canonical = JSON::PP->new->canonical->utf8;
my $count = 0;
my $limit = 2000;
while (read($file, my $chunk, 65536)) {
    $parser->incr_parse($chunk);
    while (my $spawn = $parser->incr_parse) {
        next unless ref($spawn) eq 'HASH';
        if (++$count > $limit) {
            print "Bazel action evidence truncated at $limit records.\n";
            exit 0;
        }
        my $digest = $spawn->{digest}{hash} // '';
        $digest = '-' unless $digest =~ /\A[a-f0-9]{32,128}\z/;
        my $mnemonic = $spawn->{mnemonic} // '';
        $mnemonic = 'unknown' unless $mnemonic =~ /\A[A-Za-z0-9_]{1,64}\z/;
        my $runner = $spawn->{runner} // '';
        my $result = $runner eq 'remote cache hit' ? 'remote-hit'
            : $runner eq 'disk cache hit' ? 'disk-hit'
            : $spawn->{cacheHit} ? 'cache-hit'
            : $spawn->{cacheable} ? 'executed-cacheable' : 'executed-uncacheable';
        my $action = sha256_hex($canonical->encode([
            $spawn->{targetLabel} // '', $mnemonic, $spawn->{listedOutputs} // [],
        ]));
        my @inputs = sort { $a->[0] cmp $b->[0] } map {
            [$_->{path} // '', $_->{digest}{hash} // '', $_->{symlinkTargetPath} // '']
        } @{$spawn->{inputs} // []};
        my $inputs = sha256_hex($canonical->encode(\@inputs));
        print "Bazel action evidence v1: action=$action digest=$digest inputs=$inputs mnemonic=$mnemonic result=$result\n";
    }
}
print "Bazel action evidence: $count records.\n";
PERL
}

run_release_bazel() (
    local cache_config=/run/secrets/gat_bazel_cache_rc
    if ! grep -Fqx '# gat-bazel-cache-diagnostics-v1' "$cache_config" 2>/dev/null; then
        exec bazel "$@"
    fi
    if ! command -v perl >/dev/null || ! perl -MJSON::PP -MDigest::SHA -e 'exit 0' 2>/dev/null; then
        echo 'Bazel action evidence unavailable: Perl JSON and SHA support missing.' >&2
        exec bazel "$@"
    fi
    local trace_dir trace status=0
    trace_dir=$(mktemp -d)
    trace="$trace_dir/spawns.json"
    trap 'rm -f -- "$trace" "$trace_dir/trace.bazelrc"; rmdir -- "$trace_dir"' EXIT
    printf 'build --execution_log_json_file=%s\n' "$trace" > "$trace_dir/trace.bazelrc"
    bazel --bazelrc="$trace_dir/trace.bazelrc" "$@" || status=$?
    if [[ -s "$trace" ]]; then
        report_bazel_actions "$trace" 2>/dev/null || echo 'Bazel action evidence incomplete: execution records could not be decoded.' >&2
    else
        echo 'Bazel action evidence unavailable: Bazel did not emit execution records.' >&2
    fi
    return "$status"
)

# Read Bazel's regular trace. Keep command lines and raw trace data out of CI logs.
report_bazel_timing() {
    python3 - "$1" <<'PYTHON'
import gzip
import json
import re
import sys

with gzip.open(sys.argv[1], "rt") as stream:
    events = json.load(stream)["traceEvents"]
phases = {
    event["name"]: event["ts"] for event in events
    if event.get("cat") == "build phase marker" and event.get("ph") == "i"
}
start = phases.get("Initialize command")
finish = phases.get("Complete build")
if start is not None and finish is not None:
    print(f"Bazel timing: command {(finish - start) / 1e6:.2f}s")
    execute = phases.get("Execute")
    if execute is not None:
        print(f"Bazel timing: before execution {(execute - start) / 1e6:.2f}s")

rust_actions = []
for event in events:
    if event.get("cat") != "action processing" or event.get("ph") != "X":
        continue
    if event.get("args", {}).get("mnemonic") not in ("Rustc", "Clippy"):
        continue
    # Action descriptions can contain paths. Emit only a simple crate name.
    match = re.match(r"(?:Compiling Rust \w+|Running Clippy on) ([A-Za-z0-9_]+)(?= |$)", event["name"])
    if match:
        rust_actions.append((event["dur"], event["args"]["mnemonic"], match[1]))
for duration, mnemonic, crate in sorted(rust_actions, reverse=True)[:5]:
    print(f"Bazel timing: {mnemonic} {crate} {duration / 1e6:.2f}s")
PYTHON
}

build_with_timing() (
    if ! command -v python3 >/dev/null; then
        run_release_bazel "$@" -- "${targets[@]}" "${test_targets[@]}"
        return
    fi
    local profile_dir status=0
    profile_dir=$(mktemp -d)
    trap 'rm -f -- "$profile_dir/build.json.gz"; rmdir -- "$profile_dir"' EXIT
    run_release_bazel "$@" --profile="$profile_dir/build.json.gz" -- "${targets[@]}" "${test_targets[@]}" || status=$?
    if [[ -s "$profile_dir/build.json.gz" ]]; then
        report_bazel_timing "$profile_dir/build.json.gz" 2>/dev/null ||
            echo 'Bazel timing summary unavailable: could not read the profile.' >&2
    fi
    return "$status"
)

if [[ "${1:-}" == --bazel ]]; then
    shift
    run_release_bazel "$@"
    exit
fi

if (( $# != 1 )); then
    printf 'Usage: %s OUTPUT_DIRECTORY\n' "$0" >&2
    exit 2
fi
output=${1%/}
if [[ -z "$output" || -e "$output" || -L "$output" ]]; then
    printf 'Expected a new release output directory: %s\n' "$output" >&2
    exit 2
fi

targets=()
artifacts=()
names=()
declare -A seen=()
read_manifest() {
    local manifest=$1 prefix=$2 label artifact name extra
    while read -r label artifact name extra || [[ -n "$label" ]]; do
        [[ -z "$label" || "$label" == \#* ]] && continue
        if [[ ! "$label" =~ ^//[[:alnum:]_.+/\-]*:[[:alnum:]_.+\-]+$ ||
              ! "$artifact" =~ ^[[:alnum:]_.+\-]+(/[[:alnum:]_.+\-]+)*$ ||
              "/$artifact/" == */../* ||
              ! "$name" =~ ^[[:alnum:]_][[:alnum:]_.+\-]*$ || -n "$extra" ]]; then
            printf 'Invalid release artifact declaration in %s: %s %s %s\n' "$manifest" "$label" "$artifact" "$name" >&2
            exit 2
        fi
        name="$prefix$name"
        if [[ -n "${seen[$name]:-}" ]]; then
            printf 'Duplicate release output name: %s\n' "$name" >&2
            exit 2
        fi
        seen[$name]=1
        targets+=("$label")
        artifacts+=("$artifact")
        names+=("$name")
    done < "$manifest"
}

read_manifest .bazel-release ""

if (( ${#targets[@]} == 0 )); then
    printf 'Declare at least one release artifact in .bazel-release.\n' >&2
    exit 2
fi

if [[ "${GAT_BAZEL_CI_ARTIFACTS:-}" == 1 ]]; then
    if [[ -n "${seen[ci]:-}" ]]; then
        printf 'Release output name ci conflicts with CI artifacts.\n' >&2
        exit 2
    fi
    read_manifest .bazel-ci-artifacts ci/
fi

startup_args=(--batch)
args=(--compilation_mode=opt --lockfile_mode=error)
if [[ -r /run/secrets/gat_bazel_cache_rc ]]; then
    startup_args+=(--bazelrc=/run/secrets/gat_bazel_cache_rc)
fi
if [[ -n "${GAT_BAZEL_DISK_CACHE:-}" ]]; then
    args+=(--disk_cache="$GAT_BAZEL_DISK_CACHE")
fi
if [[ -n "${GAT_BAZEL_REPOSITORY_CACHE:-}" ]]; then
    args+=(--repository_cache="$GAT_BAZEL_REPOSITORY_CACHE")
fi
# The image verifier passes test patterns through the builder stage's ARGs.
# Test and export under the same Bazel configuration.
if [[ -n "${GAT_BAZEL_TEST_TARGETS:-}" ]]; then
    read -r -a test_targets <<< "$GAT_BAZEL_TEST_TARGETS"
    for target in "${test_targets[@]}"; do
        if [[ ! "$target" =~ ^//[A-Za-z0-9_./:+,@-]+$ ]]; then
            printf 'Invalid Bazel test target: %s\n' "$target" >&2
            exit 1
        fi
    done
    if [[ "${GAT_BAZEL_CLIPPY:-}" == 1 ]]; then
        args+=(--aspects=@rules_rust//rust:defs.bzl%rust_clippy_aspect
            --output_groups=+clippy_checks --@rules_rust//rust/settings:clippy_flag=-Dwarnings)
    fi
    build_with_timing "${startup_args[@]}" build "${args[@]}" \
        --build_event_json_file="${GAT_TEST_EVENTS:-/tmp/rust-events.json}" \
        --nobuild_event_json_file_path_conversion --experimental_build_event_upload_strategy=local
else
    run_release_bazel "${startup_args[@]}" build "${args[@]}" "${targets[@]}"
fi
for artifact in "${artifacts[@]}"; do
    if [[ ! -f "bazel-bin/$artifact" || ! -x "bazel-bin/$artifact" ]]; then
        printf 'Bazel did not produce the expected executable: %s\n' "$artifact" >&2
        exit 1
    fi
done

mkdir -p -- "$(dirname -- "$output")"
stage=$(mktemp -d -- "${output%/}.XXXXXX")
trap 'rm -rf -- "$stage"' EXIT
for index in "${!artifacts[@]}"; do
    install -D -m 0755 -- "bazel-bin/${artifacts[$index]}" "$stage/${names[$index]}"
done
# mktemp uses 0700. The export is read by the image's runtime user.
chmod 0755 -- "$stage"
mv -T -- "$stage" "$output"
