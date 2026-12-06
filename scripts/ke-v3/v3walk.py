"""Runs ON Durham (python3 -c, sent by v3verify.py): a no-follow component walk under /Volumes/V3/stoarama.

stdin: NUL-separated keys (NFD, relative). argv[1]: 'md5' or 'stat'. For each key it prints one JSON line
[status, size, md5, key, stat, sha256], in input order (sha256 from the same read as the MD5; '' in stat mode), where stat is the leaf's [ino, size, mtime_ns, ctime_ns, birthtime_s,
gencount] (Durham's python 3.9 has no st_birthtime_ns; HFS+ keeps whole seconds). gencount is the HFS+ write generation
count (getattrlist ATTR_CMN_GEN_COUNT): it rises on every write and on exchangedata(2), which leaves ctime alone. No
device number: the volume is bound by its UUID, so a remount as another disk keeps every baseline:
  * Every ancestor is opened O_DIRECTORY|O_NOFOLLOW relative to its verified parent fd, and must be a directory on
    the V3 root's device. The leaf is opened O_NOFOLLOW and fstat'ed: a regular file on the same device.
  * Every component must appear byte-exactly in its parent's directory listing. HFS+ is case-insensitive, so an
    open would also succeed for a wrong-case or wrong-form alias; the listing check refuses that.
  * The MD5 is read from the same fd that was checked. Nothing below an unverified component is opened or read.
  * The leaf is fstat'ed again after the read (in stat mode, right after the first): the two tuples must be equal
    (changed otherwise: it moved while hashed), gencount must be positive (nogen otherwise), and its ctime must be in a
    whole second strictly before this host's clock read BEFORE the leaf was opened (fresh otherwise). HFS+ times are
    whole seconds, so a write in the hash's own second would leave ctime unchanged; gencount catches it too. A stat
    refresh equal to this tuple then proves the bytes unchanged since they were hashed (Mooney, Dec 5).
  * Prime first: every key is walked once without reading content (open and fstat only), then the walk waits past the
    next whole second. On Durham's V3 about a quarter of copier-finalized files get a one-time ctime bump on their
    first open (Dec 5: 73 of 313 in batch-00033, 5 of 20 probed; a second open never bumped). Without the prime that
    bump lands at or after t0 and refuses an untouched key as fresh. The prime's results are discarded; every refusal
    above still applies to the walk itself.
Status is ok, or the first refusal: missing, alias, link, device, notdir, notreg, changed, nogen, fresh,
error:<errno name>.
Read-only, and it touches only V3."""
import ctypes, errno, hashlib, json, os, stat, struct, sys, time

LIBC = ctypes.CDLL(None, use_errno=True)
ATTR_BIT_MAP_COUNT, ATTR_CMN_GEN_COUNT, FSOPT_ATTR_CMN_EXTENDED = 5, 0x00080000, 0x00000020

def gencount(fd):
    """The HFS+ write generation count of fd (fgetattrlist ATTR_CMN_GEN_COUNT), or 0 when the volume gives none."""
    al = struct.pack('=HHIIIII', ATTR_BIT_MAP_COUNT, 0, ATTR_CMN_GEN_COUNT, 0, 0, 0, 0)
    buf = ctypes.create_string_buffer(16)
    if LIBC.fgetattrlist(fd, ctypes.c_char_p(al), buf, ctypes.c_size_t(16), ctypes.c_uint(FSOPT_ATTR_CMN_EXTENDED)) != 0:
        return 0
    length, gen = struct.unpack_from('=II', buf.raw)
    return gen if length >= 8 else 0

def tuple_of(st, fd):
    return [st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns, int(st.st_birthtime), gencount(fd)]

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
    t0 = int(time.time())  # before the leaf is opened: a write in this second or later can't pass as older
    try:
        for i, part in enumerate(parts):
            if part not in listing(path, fd):
                return 'missing' if part.casefold() not in {n.casefold() for n in listing(path, fd)} else 'alias', 0, '', [], ''
            leaf = i == len(parts) - 1
            pre = os.stat(part, dir_fd=fd, follow_symlinks=False)  # type and device before open: no FIFO/device opens
            if stat.S_ISLNK(pre.st_mode):
                return 'link', 0, '', [], ''
            if pre.st_dev != dev:
                return 'device', 0, '', [], ''
            if not (stat.S_ISREG(pre.st_mode) if leaf else stat.S_ISDIR(pre.st_mode)):
                return 'notreg' if leaf else 'notdir', 0, '', [], ''
            try:
                child = os.open(part, os.O_RDONLY | os.O_NOFOLLOW if leaf else DIR, dir_fd=fd)
            except OSError as e:
                return ('link' if e.errno == errno.ELOOP else 'notdir' if e.errno == errno.ENOTDIR else
                        'error:' + errno.errorcode.get(e.errno, str(e.errno))), 0, '', [], ''
            fds.append(child)
            st = os.fstat(child)
            if leaf:
                pre = tuple_of(st, child)
            if st.st_dev != dev:
                return 'device', 0, '', [], ''
            if not leaf and not stat.S_ISDIR(st.st_mode):
                return 'notdir', 0, '', [], ''
            if leaf and not stat.S_ISREG(st.st_mode):
                return 'notreg', 0, '', [], ''
            path, fd = path + (part,), child
        digest = sha = ''
        if md5:
            h, h2 = hashlib.md5(), hashlib.sha256()
            for block in iter(lambda: os.read(fd, 8 << 20), b''):
                h.update(block)
                h2.update(block)
            digest, sha = h.hexdigest(), h2.hexdigest()
        post = os.fstat(fd)
        tup = tuple_of(post, fd)
        if tup != pre or post.st_dev != dev:
            return 'changed', post.st_size, digest, tup, sha
        if tup[5] <= 0:
            return 'nogen', post.st_size, digest, tup, sha
        if post.st_ctime_ns // 10**9 >= t0:
            return 'fresh', post.st_size, digest, tup, sha
        return 'ok', post.st_size, digest, tup, sha
    finally:
        for f in fds:
            os.close(f)

def main():
    md5 = sys.argv[1] == 'md5'
    root = os.open(ROOT, DIR)
    dev = os.fstat(root).st_dev
    assert dev == os.stat('/Volumes/V3').st_dev and os.path.ismount('/Volumes/V3'), 'root is not on the V3 mount'
    keys = [raw.decode() for raw in sys.stdin.buffer.read().split(b'\0') if raw]
    for key in keys:
        check(key, root, dev, False)
    time.sleep(1.05 - time.time() % 1)
    names.clear()  # the walk lists every directory afresh, exactly as without the prime
    for key in keys:
        status, size, digest, tup, sha = check(key, root, dev, md5)
        print(json.dumps([status, size, digest, key, tup, sha]), flush=False)
    sys.stdout.flush()

if __name__ == '__main__':
    main()
