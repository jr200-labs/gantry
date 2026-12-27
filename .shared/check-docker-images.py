#!/usr/bin/env python3
"""Build local production images and run optional repository-owned assertions."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time
import uuid

from gat_images import bake_target, staging_image_ref, staging_receipt_ref, verified_release_eligible


def read_catalog():
    catalog = Path('.github/images.yaml')
    if catalog.exists():
        return json.loads(subprocess.check_output(['yq', '-o=json', str(catalog)], text=True))
    dockerfile = 'Dockerfile' if Path('Dockerfile').is_file() else 'docker/Dockerfile'
    return {'images': [{'dockerfile': dockerfile}]}


def image_workers():
    # Leave small, constrained or unknown runners on the serial path.
    try:
        cpus = len(os.sched_getaffinity(0))
        free = int(Path("/proc/meminfo").read_text().split("MemAvailable:")[1].split()[0]) * 1024
        limits = Path("/sys/fs/cgroup")
        quota, period = (limits / "cpu.max").read_text().split()
        if quota != "max":
            cpus = min(cpus, int(quota) // int(period))
        maximum = (limits / "memory.max").read_text().strip()
        if maximum != "max":
            free = min(free, int(maximum) - int((limits / "memory.current").read_text()))
        return 2 if cpus >= 4 and free >= 8 * 1024**3 else 1
    except (AttributeError, IndexError, OSError, ValueError, ZeroDivisionError):
        return 1


def image_plan(data=None):
    if data is None:
        data = read_catalog()
    if any('seed' in key for key in data):
        raise ValueError('Obsolete Docker CI configuration')
    if 'rust' in data and 'ci-workspace-check' in data:
        raise ValueError('Run Rust workspace checks in a declared integration stage')
    parallelism = (data['ci-image-parallelism'] if 'ci-image-parallelism' in data else
                   1 if 'ci-workspace-check' in data or 'rust' in data or len(data['images']) < 2
                   else image_workers())
    if type(parallelism) is not int or not 1 <= parallelism <= 8:
        raise ValueError('ci-image-parallelism must be an integer from 1 to 8')
    entries = data['images']
    if not isinstance(entries, list) or not entries:
        raise ValueError('images must be a nonempty list')
    plan = []
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError('each image must be an object')
        for field, default in [('dockerfile', 'Dockerfile'), ('context', '.')]:
            value = entry.get(field, default)
            if not isinstance(value, str) or not value or value.startswith('-'):
                raise ValueError(f'{field} must be a nonempty path')
        contexts = entry.get('build_contexts', '')
        if not isinstance(contexts, str):
            raise ValueError('build_contexts must be a newline-delimited string')
        if any('seed' in key or key.startswith('ci-bazel-') or key == 'ci-rust-bundle' for key in entry):
            raise ValueError('Use the repository rust configuration for compiled images')
        if not isinstance(entry.get('ci-external', False), bool):
            raise ValueError('ci-external must be a boolean')
        if 'ci-revision-arg' in entry and not (
            isinstance(entry['ci-revision-arg'], str)
            and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', entry['ci-revision-arg'])
        ):
            raise ValueError('ci-revision-arg must name a Docker build argument')
        if 'ci-build-target' in entry:
            stage = entry['ci-build-target']
            if entry.get('ci-external') or not isinstance(stage, str) or not re.fullmatch(r'[a-z][a-z0-9_-]*', stage):
                raise ValueError('ci-build-target must name a Dockerfile stage for a locally checked image')
        smoke = entry.get('smoke-test')
        if smoke is not None and (
            not isinstance(smoke, list) or not smoke
            or any(not isinstance(arg, str) or not arg for arg in smoke)
        ):
            raise ValueError('smoke-test must be a nonempty argv array')
        if 'rust' in data:
            if (not verified_release_eligible(entry) or entry.get('ci-external') or contexts.strip()
                    or entry.get('context', '.') != '.' or entry.get('publish-verified') is False
                    or not re.fullmatch(r'[a-z][a-z0-9_-]*', entry.get('ci-smoke-target', ''))
                    or not entry.get('ci-build-target') or not re.fullmatch(r'[a-z0-9][a-z0-9._/-]*', entry['name'])
                    or any(old['name'] == entry['name'] for old in plan)):
                raise ValueError('Rust images require unique names, local build and smoke targets')
        elif 'ci-smoke-target' in entry:
            raise ValueError('Missing repository rust configuration')
        plan.append(entry)
    return plan, parallelism


def build_command(entry, tag, index):
    dockerfile = entry.get('dockerfile', 'Dockerfile')
    builder = os.environ.get('GAT_DOCKER_BUILDER')
    if not builder:
        return ['docker', 'build', '--tag', tag, '--file', dockerfile]
    cache = Path(os.environ['GAT_DOCKER_CACHE_DIR'])
    cache_import = cache / 'import' / str(index)
    cache_export = cache / 'export' / str(index)
    command = ['docker', 'buildx', 'build', '--builder', builder, '--load', '--progress=plain',
               '--tag', tag, '--file', dockerfile]
    if (cache_import / 'index.json').is_file():
        command.extend(['--cache-from', f'type=local,src={cache_import}'])
    if os.environ.get('GAT_DOCKER_CACHE_EXPORT') == 'true':
        cache_export.mkdir(parents=True, exist_ok=True)
        command.extend(['--cache-to', f'type=local,dest={cache_export},mode=max,ignore-error=true'])
    return command


def candidate_destination(entry, revision):
    directory = os.environ.get('GAT_DOCKER_RELEASE_CANDIDATES')
    architecture = {'X64': 'amd64', 'ARM64': 'arm64'}.get(os.environ.get('RUNNER_ARCH'))
    if (not directory or not architecture or not verified_release_eligible(entry)
            or revision != checkout_revision()):
        return None
    key = hashlib.sha256(entry['name'].encode()).hexdigest()
    path = Path(directory) / key
    path.mkdir(parents=True, exist_ok=True)
    return path, architecture


def verify_rust(config, entries):
    if not isinstance(config, dict) or config.keys() - {'unit-targets', 'integration-targets'}:
        raise ValueError('Unexpected Rust configuration')
    tests = config.get('unit-targets')
    integrations = config.get('integration-targets')
    if not isinstance(tests, list) or not tests or not all(
            isinstance(t, str) and re.fullmatch(r'//[A-Za-z0-9_./:+,@-]+', t) for t in tests):
        raise ValueError('Declare nonempty Rust unit-targets')
    if not isinstance(integrations, list) or not integrations or not all(
            isinstance(t, str) and re.fullmatch(r'[a-z][a-z0-9_-]*', t) for t in integrations):
        raise ValueError('Declare Rust integration-targets')
    builder = os.environ.get('GAT_DOCKER_BUILDER') or 'default'
    revision = checkout_revision()
    directory = os.environ.get('GAT_DOCKER_RELEASE_CANDIDATES')
    registry = os.environ.get('GAT_DOCKER_STAGING_REGISTRY')
    hosted = os.environ.get('GAT_HOSTED_ARTIFACT') == 'true'
    if directory and ((not hosted and not registry) or revision != os.environ.get('GITHUB_SHA')):
        raise ValueError('Rust publication requires Zot and the exact checkout SHA')
    root = str(Path.cwd())
    secrets = bazel_cache_secrets()
    args = {'GAT_BAZEL_TEST_TARGETS': ' '.join(tests), 'GAT_BAZEL_CLIPPY': '1',
            'GAT_BAZEL_DISK_CACHE': '/var/cache/gat-bazel'}
    if Path('.bazel-ci-artifacts').is_file():
        args['GAT_BAZEL_CI_ARTIFACTS'] = '1'
    compile_target = {'context': root, 'dockerfile': '.shared/Dockerfile.rust',
                      'contexts': {'gat-rust-inputs': 'target:inputs'}, 'args': args, 'secret': secrets}
    output_target = {'context': root, 'dockerfile': '.shared/Dockerfile.rust',
                     'contexts': {'gat-compiled': 'target:compile'}}
    rust_inputs = {'context': root, 'dockerfile': 'Dockerfile', 'target': 'ci-rust-inputs'}
    image = os.environ.get('GAT_RUST_BUILDER_IMAGE', '')
    shared_stage = 'FROM ${GAT_RUST_BUILDER} AS ci-rust-inputs-prebuilt'
    dockerfile = Path('Dockerfile')
    uses_shared_builder = dockerfile.is_file() and shared_stage in dockerfile.read_text().splitlines()
    if uses_shared_builder and (image or os.environ.get('GITHUB_ACTIONS') == 'true'):
        if not re.fullmatch(r'[a-z0-9]+(?:[.-][a-z0-9]+)*(?::[0-9]{1,5})?/jr200-labs/gat-rust-builder@sha256:[a-f0-9]{64}', image):
            raise ValueError('The shared Rust builder requires the published release digest')
        rust_inputs.update(target='ci-rust-inputs-prebuilt', args={'GAT_RUST_BUILDER': image})

    graph = {'inputs': rust_inputs,
             'compile': {**compile_target, 'target': 'compile'},
             'bundle': {**output_target, 'target': 'bundle'},
             'unit': {**output_target, 'target': 'unit', 'no-cache-filter': ['unit'],
                      'output': ['type=cacheonly']}}
    selected = ['unit']
    exports = []
    metadata = Path(directory) / 'metadata.json' if directory else None
    for index, entry in enumerate(entries):
        key, check = f'image{index}', f'smoke{index}'
        base = {'context': root, 'dockerfile': entry.get('dockerfile', 'Dockerfile')}
        image = {**base, 'target': entry['ci-build-target'], 'args': {'SOURCE_REVISION': revision, 'SOURCE_DIRTY': 'false'},
                 'contexts': {'gat-rust-bundle': 'target:bundle'}, 'output': ['type=cacheonly'],
                 'no-cache-filter': integrations}
        stage = entry['ci-smoke-target']
        graph[key] = image
        graph[check] = {**base, 'target': stage, 'contexts': {'gat-image': f'target:{key}'},
                        'no-cache-filter': [stage], 'output': ['type=cacheonly']}
        selected.append(check)
        if directory:
            destination = candidate_destination(entry, revision)
            if not destination:
                raise ValueError('Invalid native release platform or revision')
            path, arch = destination
            ref = None
            if hosted:
                image.update(output=[f'type=oci,tar=false,dest={path}/image'])
            else:
                ref = staging_image_ref(registry, os.environ['GITHUB_REPOSITORY'], entry['name'], revision, arch)
                image.update(tags=[ref], output=['type=registry,oci-mediatypes=true'])
            image.update(labels={'org.opencontainers.image.revision': revision,
                                 'org.opencontainers.image.source': os.environ['GITHUB_SERVER_URL'] + '/'
                                 + os.environ['GITHUB_REPOSITORY']},
                         attest=['type=provenance,disabled=true', 'type=sbom,disabled=true'])
            selected.append(key)
            exports.append((key, entry['name'], path, arch, ref))
    if directory:
        for target in graph.values():
            target['platforms'] = ['linux/' + arch]
    started = time.monotonic()
    bake_target(builder, graph, selected, [Path(s['src']) for s in secrets], metadata,
                write_path=Path(directory) if directory else None).check_returncode()
    print(f'Rust bundle and verification completed in {time.monotonic() - started:.1f}s', flush=True)
    if not directory:
        return
    results = json.loads(metadata.read_text())
    receipts = []
    for key, name, path, arch, ref in exports:
        digest = results[key]['containerimage.digest']
        if not re.fullmatch(r'sha256:[a-f0-9]{64}', digest):
            raise ValueError('Invalid verified digest')
        (path / 'proof.json').write_text(json.dumps(dict(name=name, architecture=arch,
                                                       revision=revision, digest=digest)))
        if ref:
            receipt = staging_receipt_ref(ref, os.environ['GITHUB_RUN_ID'], os.environ['GITHUB_RUN_ATTEMPT'])
            receipts.append((path, receipt))
    for path, receipt in receipts:
        subprocess.run(['oras', 'push', receipt, '--artifact-type', 'application/vnd.gat.release-proof.v1+json',
                        'proof.json:application/json'], cwd=path, check=True)
        print(f'Staged verified image receipt {receipt}.', flush=True)


def bazel_cache_secrets():
    if os.environ.get('GAT_BAZEL_REMOTE_CACHE') != 'true':
        return []
    writer_rc = os.environ.get('GAT_BAZEL_CACHE_WRITE_RC')
    return [
        {'id': 'gat_bazel_cache_rc', 'src': writer_rc or os.environ.get('GAT_BAZEL_CACHE_READ_RC') or '/etc/bazel-cache/remote.bazelrc'},
        {'id': 'gat_bazel_cache_ca', 'src': '/etc/bazel-cache/ca.crt'},
    ]


def image_build_args(entry):
    args = {}
    if 'ci-revision-arg' in entry:
        args[entry['ci-revision-arg']] = checkout_revision()
    if os.environ.get('GAT_BAZEL_DISK_CACHE') == 'true':
        args['GAT_BAZEL_DISK_CACHE'] = '/var/cache/gat-bazel'
    return args


def checkout_revision():
    return subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()


def verify_image(index, entry):
    if entry.get('ci-external'):
        return
    tag = f'gat-ci:{uuid.uuid4().hex}'
    command = build_command(entry, tag, index)
    if 'ci-build-target' in entry:
        command.extend(['--target', entry['ci-build-target']])
    for context in entry.get('build_contexts', '').splitlines():
        if context.strip():
            command.extend(['--build-context', context.strip()])
    for name, value in image_build_args(entry).items():
        command.extend(['--build-arg', f'{name}={value}'])
    context = entry.get('context', '.')
    if Path(context).is_dir():
        for secret in bazel_cache_secrets():
            command.extend(['--secret', f"id={secret['id']},src={secret['src']}"])
    command.append(context)
    try:
        started = time.monotonic()
        subprocess.run(command, check=True)
        print(f"Image {index + 1} build and load: {time.monotonic() - started:.1f}s", flush=True)
        if entry.get('smoke-test'):
            started = time.monotonic()
            subprocess.run([*entry['smoke-test'], tag], check=True)
            print(f"Image {index + 1} smoke test: {time.monotonic() - started:.1f}s", flush=True)
    finally:
        subprocess.run(['docker', 'image', 'rm', tag], check=False)


def verify_images(entries, parallelism):
    if parallelism == 1:
        for index, entry in enumerate(entries):
            verify_image(index, entry)
        return

    with ThreadPoolExecutor(max_workers=parallelism) as workers:
        checks = [workers.submit(verify_image, index, entry) for index, entry in enumerate(entries)]
        for check in checks:
            check.result()


def main():
    data = read_catalog()
    entries, parallelism = image_plan(data)
    if 'rust' in data:
        verify_rust(data['rust'], entries)
        return
    field = 'ci-workspace-check'
    if field not in data:
        verify_images(entries, parallelism)
        return
    command = data[field]
    if not isinstance(command, list) or not command or not all(isinstance(arg, str) and arg for arg in command):
        raise ValueError(f'{field} must be a nonempty argv array')
    with ThreadPoolExecutor(max_workers=1) as pool:
        workspace = pool.submit(subprocess.run, command, check=True)
        verify_images(entries, parallelism)
        workspace.result()


if __name__ == '__main__':
    main()
