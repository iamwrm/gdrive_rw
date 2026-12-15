#!/usr/bin/env python3
"""Explicit opt-in integration test using one newly created disposable Drive folder."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import uuid


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('binary', type=Path)
    parser.add_argument('--create-disposable-drive-folder', action='store_true', required=True)
    parser.add_argument('--mirror', action='store_true', help='exercise moves and recoverable trash on disposable files')
    parser.add_argument('--restart', action='store_true', help='kill worker after queue checkpoint, then restart')
    args = parser.parse_args()
    home = Path.home()
    creds = json.loads((home / '.drivepair/auth.json').read_text())
    if creds.pop('read_only', False):
        parser.error('requires write access')
    creds['grant_type'] = 'refresh_token'
    with urllib.request.urlopen('https://oauth2.googleapis.com/token', urllib.parse.urlencode(creds).encode(), timeout=30) as r:
        token = json.load(r)['access_token']

    def api(path='', method='GET', body=None):
        request = urllib.request.Request('https://www.googleapis.com/drive/v3/files' + path,
            method=method, headers={'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'},
            data=json.dumps(body).encode() if body is not None else None)
        with urllib.request.urlopen(request, timeout=30) as r:
            return json.load(r)

    def children(parent):
        query = urllib.parse.urlencode({'q': f"'{parent}' in parents and trashed=false",
                                       'fields': 'files(id,name,md5Checksum)'})
        return api('?' + query)['files']

    name = 'drivepair-bench-' + uuid.uuid4().hex
    folder = api('', 'POST', {'name': name, 'mimeType': 'application/vnd.google-apps.folder'})['id']
    cmd = [str(args.binary.resolve()), 'workspace']
    local = home / 'DriveWork' / name
    state = home / '.drivepair/workspaces' / name
    print('Disposable test:', name, flush=True)
    try:
        api('', 'POST', {'name': 'notes.txt', 'parents': [folder], 'mimeType': 'text/plain'})
        options = ['--mirror'] if args.mirror else []
        subprocess.run(cmd + ['checkout', name, '/' + name] + options, check=True)
        assert (local / 'notes.txt').read_bytes() == b''
        worker = subprocess.Popen(cmd + ['watch', name])
        try:
            start = time.monotonic()
            (local / 'src').mkdir()
            for i in range(16):
                (local / 'src' / f'unit{i}.py').write_text(f'n = {i}\n')
            (local / '.notes.txt.swp').write_bytes(b'local only')
            for i in range(50):
                tmp = local / 'save.tmp'
                tmp.write_text(str(i))
                tmp.replace(local / 'notes.txt')
            if args.restart:
                queue = state / 'queue.json'
                while time.monotonic() - start < 10:
                    if queue.exists() and 'notes.txt' in json.loads(queue.read_text()):
                        break
                    time.sleep(.01)
                else:
                    raise RuntimeError('queue not checkpointed')
                worker.kill()
                worker.wait(timeout=10)
                assert json.loads(queue.read_text())['notes.txt'].get('Attempts', 0) == 0
                worker = subprocess.Popen(cmd + ['watch', name])
                print('Restarted after SIGKILL with a persisted upload queue.', flush=True)
            time.sleep(1.5)  # allow the first stable batch to start
            result = subprocess.check_output([sys.executable, str(Path(__file__).with_name('worktree.py')), str(local)])
            print(result.decode(), flush=True)
            while time.monotonic() - start < 90:
                status = subprocess.check_output(cmd + ['status', name], text=True)
                if ' 0 pending,' in status:
                    break
                time.sleep(.5)
            else:
                raise RuntimeError('timed out waiting for uploader')
            print(status.strip(), 'elapsed:', round(time.monotonic()-start, 2), flush=True)
            assert worker.poll() is None
        finally:
            worker.terminate()
            worker.wait(timeout=30)
        top = children(folder)
        assert sorted(i['name'] for i in top) == ['notes.txt', 'src']
        byname = {i['name']: i for i in top}
        assert byname['notes.txt']['md5Checksum'] == hashlib.md5(b'49').hexdigest()
        uploaded = children(byname['src']['id'])
        assert len(uploaded) == 16
        for f in uploaded:
            assert f['md5Checksum'] == hashlib.md5((local / 'src' / f['name']).read_bytes()).hexdigest()
        subprocess.run(cmd + ['checkout', name + '-verify', folder], check=True)
        restored = local.with_name(name + '-verify')
        assert (restored / 'notes.txt').read_text() == '49'
        for f in uploaded:
            assert (restored / 'src' / f['name']).read_bytes() == (local / 'src' / f['name']).read_bytes()
        print('Verified final atomic save, 16 nested files, swap exclusion and fresh checkout.')
        if args.mirror:
            notes_id = byname['notes.txt']['id']
            src_id = byname['src']['id']
            (local / 'notes.txt').rename(local / 'src' / 'moved.txt')
            subprocess.run(cmd + ['push', name], check=True)
            assert any(f['name'] == 'moved.txt' and f['id'] == notes_id for f in children(src_id))
            (local / 'src').rename(local / 'lib')
            subprocess.run(cmd + ['push', name], check=True)
            assert any(f['name'] == 'lib' and f['id'] == src_id for f in children(folder))
            print('Verified file move and folder rename with unchanged Drive IDs.')
            worker = subprocess.Popen(cmd + ['watch', name])
            try:
                (local / 'lib' / 'moved.txt').unlink()
                time.sleep(3)
                assert not api('/' + notes_id + '?fields=trashed')['trashed']
                for _ in range(25):
                    time.sleep(2)
                    if api('/' + notes_id + '?fields=trashed')['trashed']:
                        break
                else:
                    raise RuntimeError('trash not acknowledged')
                assert len(children(src_id)) == 16
                print('Verified delayed Drive trash; all siblings retained.')
            finally:
                worker.terminate()
                worker.wait(timeout=30)
    finally:
        api('/' + folder, 'PATCH', {'trashed': True})
        for directory in [local, state, local.with_name(name + '-verify'), state.with_name(name + '-verify')]:
            if directory.is_dir():
                shutil.rmtree(directory)
        print('Trashed disposable Drive folder and removed test worktree.')


if __name__ == '__main__':
    main()
