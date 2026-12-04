"""Runs ON Durham (python3 -c, sent by v3verify.py): a no-follow component walk under /Volumes/V3/stoarama.

stdin: NUL-separated keys (NFD, relative). argv[1]: 'md5' or 'stat'. For each key it prints one JSON line
[status, size, md5, key], in input order:
  * Every ancestor is opened O_DIRECTORY|O_NOFOLLOW relative to its verified parent fd, and must be a directory on
    the V3 root's device. The leaf is opened O_NOFOLLOW and fstat'ed: a regular file on the same device.
  * Every component must appear byte-exactly in its parent's directory listing. HFS+ is case-insensitive, so an
    open would also succeed for a wrong-case or wrong-form alias; the listing check refuses that.
  * The MD5 is read from the same fd that was checked. Nothing below an unverified component is opened or read.
Status is ok, or the first refusal: missing, alias, link, device, notdir, notreg, error:<errno name>.
Read-only, and it touches only V3."""
import errno, hashlib, json, os, stat, sys

ROOT = '/Volumes/V3/stoarama'
DIR = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
names = {}

def listing(path, fd):
    if path not in names:
        names[path] = frozenset(os.listdir(fd))
    return names[path]

def check(key, root, dev, md5):
    parts = key.split('/')
    fds, path, fd = [], (), root
    try:
        for i, part in enumerate(parts):
            if part not in listing(path, fd):
                return 'missing' if part.casefold() not in {n.casefold() for n in listing(path, fd)} else 'alias', 0, ''
            leaf = i == len(parts) - 1
            pre = os.stat(part, dir_fd=fd, follow_symlinks=False)  # type and device before open: no FIFO/device opens
            if stat.S_ISLNK(pre.st_mode):
                return 'link', 0, ''
            if pre.st_dev != dev:
                return 'device', 0, ''
            if not (stat.S_ISREG(pre.st_mode) if leaf else stat.S_ISDIR(pre.st_mode)):
                return 'notreg' if leaf else 'notdir', 0, ''
            try:
                child = os.open(part, os.O_RDONLY | os.O_NOFOLLOW if leaf else DIR, dir_fd=fd)
            except OSError as e:
                return ('link' if e.errno == errno.ELOOP else 'notdir' if e.errno == errno.ENOTDIR else
                        'error:' + errno.errorcode.get(e.errno, str(e.errno))), 0, ''
            fds.append(child)
            st = os.fstat(child)
            if st.st_dev != dev:
                return 'device', 0, ''
            if not leaf and not stat.S_ISDIR(st.st_mode):
                return 'notdir', 0, ''
            if leaf and not stat.S_ISREG(st.st_mode):
                return 'notreg', 0, ''
            path, fd = path + (part,), child
        digest = ''
        if md5:
            h = hashlib.md5()
            for block in iter(lambda: os.read(fd, 8 << 20), b''):
                h.update(block)
            digest = h.hexdigest()
        return 'ok', st.st_size, digest
    finally:
        for f in fds:
            os.close(f)

def main():
    md5 = sys.argv[1] == 'md5'
    root = os.open(ROOT, DIR)
    dev = os.fstat(root).st_dev
    assert dev == os.stat('/Volumes/V3').st_dev and os.path.ismount('/Volumes/V3'), 'root is not on the V3 mount'
    for raw in sys.stdin.buffer.read().split(b'\0'):
        if raw:
            key = raw.decode()
            print(json.dumps([*check(key, root, dev, md5), key]), flush=False)
    sys.stdout.flush()

if __name__ == '__main__':
    main()
