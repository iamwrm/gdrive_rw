#!/usr/bin/env python3
"""Opt-in live smoke test. All credentials and processes stay on the EC2 host."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import tempfile
import time
import urllib.parse
import urllib.request
import uuid

from fs import FOLDER, pending, save, unmount, wait


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('binary', type=Path)
    parser.add_argument('auth', type=Path)
    parser.add_argument('--create-disposable-drive-folder', action='store_true', required=True)
    args = parser.parse_args()
    if not __debug__ or not args.binary.is_absolute() or not args.auth.is_absolute():
        parser.error('requires assertions and absolute paths')
    auth = json.loads(args.auth.read_bytes())
    if auth.get('read_only', False):
        parser.error('requires write-enabled credentials')
    params = {key: auth[key] for key in ('client_id', 'client_secret', 'refresh_token')}
    params['grant_type'] = 'refresh_token'
    opener = urllib.request.build_opener(NoRedirect)
    with opener.open('https://oauth2.googleapis.com/token', urllib.parse.urlencode(params).encode(), timeout=20) as r:
        token = json.load(r)['access_token']
    nonce = uuid.uuid4().hex
    name = 'drivepair-fs-test-' + nonce
    doc = 'probe-' + nonce
    fields = 'id,name,mimeType,appProperties,ownedByMe,trashed,parents'
    meta = dict(name=name, mimeType=FOLDER, appProperties={'drivepairProbe': nonce})

    def api(suffix, method='GET', body=None):
        req = urllib.request.Request('https://www.googleapis.com/drive/v3/files' + suffix,
                                     data=None if body is None else json.dumps(body).encode(), method=method,
                                     headers={'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'})
        with opener.open(req, timeout=20) as r:
            return json.load(r)

    created = api('?fields=' + fields, 'POST', meta)
    uid = created['id']
    print('New disposable folder:', name, uid, flush=True)
    if not re.fullmatch(r'[A-Za-z0-9_-]+', uid) or uid == 'root':
        raise RuntimeError('invalid folder identity; no further operations')

    def verify():
        f = api('/' + uid + '?fields=' + fields)
        if (f['id'] != uid or not f['ownedByMe'] or f['trashed'] or len(f['parents']) != 1
                or f['parents'] != created['parents'] or any(f.get(k) != v for k, v in meta.items())):
            raise RuntimeError('folder identity changed; refusing to proceed')

    def children():
        query = urllib.parse.urlencode({'q': f"'{uid}' in parents and trashed=false",
                                        'fields': 'nextPageToken,incompleteSearch,files(id,name,parents,md5Checksum)'})
        result = api('?' + query)
        if result.get('incompleteSearch') or result.get('nextPageToken'):
            raise RuntimeError('unexpected listing')
        return result['files']

    @contextmanager
    def mounted():
        home = Path(tempfile.mkdtemp(prefix='pair-live-', dir=Path.home()))
        (home / '.drivepair').mkdir(mode=0o700)
        link = home / '.drivepair/auth.json'
        link.symlink_to(args.auth)
        mnt = home / 'mnt'
        mnt.mkdir()
        print('Fresh live state:', home, flush=True)
        try:
            command = [args.binary, 'fs', '--write-back', '--folder', uid, str(mnt)]
            proc = subprocess.Popen(command, env=dict(os.environ, HOME=str(home)))
            try:
                wait(lambda: proc.poll() is not None or os.path.ismount(mnt), 35)
                if proc.poll() is not None:
                    raise RuntimeError('mount failed')
                yield mnt, home
            finally:
                try:
                    unmount(mnt)
                    if proc.wait(timeout=20) != 0:
                        raise RuntimeError('mount process failed')
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait(timeout=5)
                        unmount(mnt)
        finally:
            link.unlink(missing_ok=True)
        shutil.rmtree(home)

    def interrupted(*_):
        raise TimeoutError('live test deadline')

    signal.signal(signal.SIGTERM, interrupted)
    try:
        verify()
        if children():
            raise RuntimeError('new folder was not empty')
        with mounted() as (mnt, home):
            assert not list(mnt.iterdir())
            start = time.monotonic()
            save(mnt / doc, b'first')
            foreground = time.monotonic() - start
            wait(lambda: not pending(args.binary, home, uid), 75)
            print('Live create foreground/cloud seconds:', foreground, time.monotonic() - start)
            verify()
            first = children()
            assert len(first) == 1 and first[0]['name'] == doc and first[0]['parents'] == [uid]
            assert first[0]['md5Checksum'] == hashlib.md5(b'first').hexdigest()
            start = time.monotonic()
            tmp = mnt / ('.' + doc + '.swp')
            save(tmp, b'atomic replacement')
            tmp.replace(mnt / doc)
            foreground = time.monotonic() - start
            wait(lambda: not pending(args.binary, home, uid), 75)
            print('Live replace foreground/cloud seconds:', foreground, time.monotonic() - start)
            second = children()
            assert len(second) == 1 and second[0]['id'] == first[0]['id']
            assert second[0]['md5Checksum'] == hashlib.md5(b'atomic replacement').hexdigest()
        verify()
        with mounted() as (mnt, _):
            assert (mnt / doc).read_bytes() == b'atomic replacement'
        print('Verified fresh cold mount and acknowledged content.')
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        verify()
        if any(f['name'] != doc or f['parents'] != [uid] for f in children()):
            raise RuntimeError('unexpected child; refusing to trash folder')
        result = api('/' + uid + '?fields=id,trashed', 'PATCH', {'trashed': True})
        assert result['id'] == uid and result['trashed']
        print('Verified trash of disposable folder:', name)


if __name__ == '__main__':
    main()
