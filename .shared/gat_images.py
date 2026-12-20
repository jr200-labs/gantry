"""Shared BuildKit operations for image and workspace checks."""
import json
import re
import subprocess


def verified_release_eligible(entry):
    return bool(entry.get('ci-smoke-target') and entry.get('name'))


def staging_image_ref(registry, repository, name, revision, architecture):
    if not re.fullmatch(r'[a-z0-9]+(?:[.-][a-z0-9]+)*(?::[0-9]{1,5})?', registry):
        raise ValueError('invalid staging registry host')
    repository = repository.lower()
    if (not re.fullmatch(r'[a-z0-9_.-]+/[a-z0-9_.-]+', repository)
            or not re.fullmatch(r'[a-z0-9]+(?:[._/-][a-z0-9]+)*', name)
            or not re.fullmatch(r'[a-f0-9]{40}', revision)
            or architecture not in ('amd64', 'arm64')):
        raise ValueError('invalid staged image identity')
    return f'{registry}/ci-staging/{repository}/{name}:verified-{revision}-{architecture}'


def staging_receipt_ref(image, run_id, attempt):
    if not all(re.fullmatch(r'[1-9][0-9]*', str(number)) for number in (run_id, attempt)):
        raise ValueError('invalid staging receipt run')
    return f'{image}-receipt-{run_id}-{attempt}'


def bake_target(builder, targets, name, read_paths, metadata_file=None, *, write_path=None):
    command = ['docker', 'buildx', 'bake', '--builder', builder, '--progress=plain']
    if metadata_file is not None:
        command.extend(['--metadata-file', str(metadata_file)])
    for path in read_paths:
        command.extend(['--allow', f'fs.read={path}'])
    if write_path is not None:
        command.extend(['--allow', f'fs.write={write_path}'])
    names = [name] if isinstance(name, str) else name
    return subprocess.run([*command, '-f', '-', *names], text=True,
                          input=json.dumps({'target': targets}))
