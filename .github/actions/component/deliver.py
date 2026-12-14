"""Bind an immutable release to one run and wait for a signed, attempt-specific response."""

import base64
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

BASE = 'https://app.kindlingai.dev/dl/components'
PUBLIC_KEY = '05BWHMUJMB74NRrRQ45D8z7x1+7OMGWeJ4pUVUliXyU='
REPOS = {'model-loader': 'model-loader', 'tessera': 'tesserax', 'mentat': 'mentat',
         'realmark': 'realmark', 'exlr8enc': 'exlr8enc'}


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def run(*args, **kwargs):
    return subprocess.check_output(args, timeout=120, **kwargs).decode().strip()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def image_specs(lines):
    images = []
    for line in lines.strip().splitlines():
        ref, canary, stable = line.split()
        repo = ref.rsplit(':', 1)[0]
        require(re.fullmatch(r'(ghcr\.io/kindlingai|docker\.io/mmastrac)/[a-z0-9-]+:[\w.-]+', ref),
                'unexpected image repository')
        require(canary.startswith('canary') and stable in ('latest', 'rocm', 'vproj', 'dev'), 'invalid aliases')
        digest = run('crane', 'digest', ref)
        require(re.fullmatch('sha256:[0-9a-f]{64}', digest), 'invalid image digest')
        images.append({'repository': repo, 'ref': ref, 'digest': digest, 'canary': canary, 'stable': stable})
    return images


def verify_images(images, phase):
    for image in images:
        repo = image['repository']
        require(image['ref'].rsplit(':', 1)[0] == repo and
                re.fullmatch(r'(ghcr\.io/kindlingai|docker\.io/mmastrac)/[a-z0-9-]+', repo),
                'unexpected image repository')
        require(image['canary'].startswith('canary') and image['stable'] in ('latest', 'rocm', 'vproj', 'dev'),
                'unexpected channel')
        require(run('crane', 'digest', image['ref']) == image['digest'], 'versioned image changed')
        if phase != 'canary':
            require(run('crane', 'digest', repo + ':' + image['canary']) == image['digest'],
                    'canary no longer points to candidate')


def move_images(images, phase):
    for image in images:
        repo, digest = image['repository'], image['digest']
        alias = image[phase]
        run('crane', 'tag', f'{repo}@{digest}', alias)
        require(run('crane', 'digest', f'{repo}:{alias}') == digest, f'{repo}:{alias} readback failed')


def fetch(url):
    with tempfile.NamedTemporaryFile() as out:
        code = run('curl', '--proto', '=https', '-sS', '--max-time', '30', '--max-filesize', '1048576',
                   '-o', out.name, '-w', '%{http_code}', url)
        if code == '404':
            return None
        require(code == '200', f'channel read failed: HTTP {code}')
        return out.read()


def signed(url):
    raw, sig = fetch(url), fetch(url + '.sig')
    if raw is None or sig is None:
        return None
    with tempfile.TemporaryDirectory() as directory:
        key, message, signature = (Path(directory) / n for n in ('pub', 'msg', 'sig'))
        key.write_bytes(bytes.fromhex('302a300506032b6570032100') + base64.b64decode(PUBLIC_KEY))
        signature.write_bytes(base64.b64decode(sig.strip(), validate=True))
        message.write_bytes(raw)
        run('openssl', 'pkeyutl', '-verify', '-rawin', '-pubin', '-keyform', 'DER',
            '-inkey', str(key), '-in', str(message), '-sigfile', str(signature))
    return json.loads(raw)


def await_receipt(url, payload, timeout=1200):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        reply = signed(url)
        if reply is not None:
            require(reply.get('request') == payload and reply.get('result') == 'success',
                    'delivery failed or signed response is for a different candidate')
            return
        time.sleep(15)
    raise SystemExit('no signed response; inspect delivery before retrying')


def dispatch(payload, version):
    token = os.environ.pop('DISPATCH_TOKEN')
    receiver = os.environ['RECEIVER']
    require(token and re.fullmatch('[a-z0-9-]+', receiver), 'missing dispatch credentials')
    body = json.dumps({'event_type': 'component-release', 'client_payload': payload}).encode()
    # Errors from the dispatch endpoint can include receiver details.
    result = subprocess.run(['gh', 'api', f'repos/kindlingai/{receiver}/dispatches', '--input', '-'],
                            input=body, capture_output=True, env={**os.environ, 'GH_TOKEN': token}, timeout=45)
    require(result.returncode == 0, 'component dispatch rejected')
    file = f"{payload['phase']}-{payload['request']}-{payload['try']}.json"
    url = f"{BASE}/{payload['name']}/{version}/receipts/{file}"
    await_receipt(url, payload)
    with open(os.environ['GITHUB_STEP_SUMMARY'], 'a') as summary:
        print(f"Verified [{payload['phase']} receipt]({url}) for `{payload['digest']}`.", file=summary)


def main():
    env = os.environ
    repo, phase, tag = env['GITHUB_REPOSITORY'], env['PHASE'], env['TAG']
    require(repo.startswith('kindlingai/') and phase in ('canary', 'prepare', 'stable'), 'invalid sender')
    name = REPOS[repo.split('/')[1]]
    require(re.fullmatch(r'v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)', tag), 'expected vX.Y.Z')
    if phase != 'canary':
        require(env['GITHUB_REF'] == 'refs/heads/main' and env['GITHUB_EVENT_NAME'] == 'workflow_dispatch'
                and env['GITHUB_ACTOR_ID'] in ('137969418', '512240')
                and env['GITHUB_ACTOR'] == env['GITHUB_TRIGGERING_ACTOR'], 'owner dispatch on main required')
    commit = run('gh', 'api', f'repos/{repo}/commits/refs/tags/{tag}', '--jq', '.sha')
    require(re.fullmatch('[0-9a-f]{40}', commit), 'invalid commit')
    version = commit if name == 'exlr8enc' else tag[1:]
    release = json.loads(run('gh', 'api', f'repos/{repo}/releases/tags/{tag}'))
    assets = {a['name']: a['digest'] for a in release['assets']}
    require(not release['draft'] and 'WITHDRAWN' not in assets, 'candidate unavailable or withdrawn')
    require(re.fullmatch('sha256:[0-9a-f]{64}', assets.get('SHA256SUMS') or ''), 'missing checksums')
    with tempfile.TemporaryDirectory() as tmp:
        file = Path(tmp) / 'component-candidate.json'
        if file.name in assets:
            run('gh', 'release', 'download', tag, '-R', repo, '-p', file.name, '-D', tmp)
            require(assets[file.name] == 'sha256:' + sha(file.read_bytes()), 'candidate digest mismatch')
            candidate = json.loads(file.read_bytes())
        else:
            require(phase == 'canary' and release['prerelease'], 'no staged candidate')
            candidate = {'name': name, 'tag': tag, 'sha': commit, 'run': env['GITHUB_RUN_ID'],
                         'attempt': env['GITHUB_RUN_ATTEMPT'], 'checksums': assets['SHA256SUMS'],
                         'images': image_specs(env['IMAGES']), 'cli': '0.4.7', 'protocol': 1}
            file.write_text(json.dumps(candidate, sort_keys=True) + '\n')
            run('gh', 'release', 'upload', tag, str(file), '-R', repo)
        digest = sha(file.read_bytes())
    require(candidate['name'] == name and candidate['sha'] == commit and candidate['tag'] == tag
            and candidate['checksums'] == assets['SHA256SUMS'], 'release changed; issue a new version')
    if phase == 'canary':
        require(candidate['run'] == env['GITHUB_RUN_ID'] and release['prerelease'], 'use original release run')
    if phase == 'stable':
        require(env.get('PREPARED_DIGEST') == digest, 'candidate changed after preflight')
        previous = env['PREVIOUS_STABLE']
    else:
        pointer = signed(f'{BASE}/{name}/stable.json')
        require((pointer and pointer['name'] == name) or (pointer is None and name == 'realmark'),
                'missing or wrong signed stable pointer')
        previous = pointer['version'] if pointer else 'none'
    payload = {k: candidate[k] for k in ('name', 'tag', 'sha', 'run', 'attempt')}
    payload.update(phase=phase, digest=digest, request=env['GITHUB_RUN_ID'], previous=previous)
    payload['try'] = env['GITHUB_RUN_ATTEMPT']
    images = candidate['images']
    verify_images(images, phase)
    if phase == 'prepare':
        with open(env['GITHUB_STEP_SUMMARY'], 'a') as summary:
            print(f'### {name} `{previous}` → `{version}`\n\nCommit `{commit}`', file=summary)
            for image in images:
                print(f"\n`{image['ref']}` → `{image['digest']}`", file=summary)
        dispatch(payload, version)
        with open(env['GITHUB_ENV'], 'a') as output:
            print(f'PREPARED_DIGEST={digest}\nPREVIOUS_STABLE={previous}', file=output)
    else:
        if phase == 'stable':
            move_images(images, phase)
        dispatch(payload, version)
        if phase == 'canary':
            move_images(images, phase)
        else:
            run('gh', 'release', 'edit', tag, '-R', repo, '--prerelease=false', '--latest')
            require(run('gh', 'api', f'repos/{repo}/releases/latest', '--jq', '.tag_name') == tag,
                    'GitHub latest readback failed')


if __name__ == '__main__':
    main()
