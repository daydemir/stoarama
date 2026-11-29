# /usr/bin/python3 -I ops/jelly/r2prune/kbuild/build_lineage.py TSV OUT
# Offline: turns the collation lineage export into r2prune's --lineage JSONL.
#
# The input is TSV with one row per source raw:
#   output_key <TAB> output_size <TAB> source_key <TAB> source_size
# The output is one JSON object per line, sorted by output_key:
#   {"key": "<output key>", "size": <bytes>, "sources": [{"key": "<raw key>", "size": <bytes>}, ...]}
#
# Owner, 2026-11-29: the 0.826 TB of in-window old-generation joined outputs stay
# proved by "every source raw on the NAS by path+size, with the freshness rule",
# so a --lineage row names the output and every raw it was collated from.
#
# The builder refuses rather than guessing: an empty field, a non-positive or
# non-integer size, a repeated source of one output, a row appearing twice with
# another size, and any output whose rows disagree on its own size. A source raw
# must be a managed/acct-47/ key, the one prefix whose NAS relative path r2prune
# maps. It never reads or writes anything but its two arguments.
import json
import sys

NAS_PREFIX = 'managed/acct-47/'


def fail(msg):
    sys.exit(f'build_lineage: {msg}')


def parse_rows(lines):
    out = {}
    out_size = {}
    for n, line in enumerate(lines, 1):
        if not line.strip():
            continue
        cols = line.rstrip('\n').split('\t')
        if len(cols) != 4:
            fail(f'line {n}: want 4 tab-separated columns, got {len(cols)}')
        out_key, size, src_key, src_size = cols
        if not out_key or not src_key:
            fail(f'line {n}: empty output or source key')
        if out_key != out_key.strip() or src_key != src_key.strip():
            fail(f'line {n}: padded output or source key')
        if not src_key.startswith(NAS_PREFIX) or src_key == NAS_PREFIX:
            fail(f'line {n}: source {src_key!r} is not a {NAS_PREFIX} key')
        try:
            out_bytes, src_bytes = int(size), int(src_size)
        except ValueError:
            fail(f'line {n}: size {size!r} or {src_size!r} is not an integer')
        if out_bytes <= 0 or src_bytes <= 0:
            fail(f'line {n}: non-positive size {out_bytes} or {src_bytes}')
        if out_key in out_size and out_size[out_key] != out_bytes:
            fail(f'{out_key!r}: rows disagree on its size, {out_size[out_key]} and {out_bytes}')
        out_size[out_key] = out_bytes
        sources = out.setdefault(out_key, {})
        if src_key in sources and sources[src_key] != src_bytes:
            fail(f'{out_key!r}: source {src_key!r} appears at two sizes, {sources[src_key]} and {src_bytes}')
        sources[src_key] = src_bytes
    if not out:
        fail('no rows: an empty lineage file proves nothing')
    return out, out_size


def render(rows, out_size):
    return ''.join(json.dumps({
        'key': key,
        'size': out_size[key],
        'sources': [{'key': s, 'size': rows[key][s]} for s in sorted(rows[key])],
    }, sort_keys=False) + '\n' for key in sorted(rows))


def main(argv):
    if len(argv) != 3:
        fail('usage: build_lineage.py TSV OUT')
    src, dst = argv[1], argv[2]
    try:
        with open(src) as f:
            rows, out_size = parse_rows(f)
    except OSError as e:
        fail(f'{src}: {e}')
    body = render(rows, out_size)
    try:
        with open(dst, 'w') as f:
            f.write(body)
    except OSError as e:
        fail(f'{dst}: {e}')
    sources = sum(len(s) for s in rows.values())
    sys.stderr.write(f'wrote {len(rows)} outputs and {sources} source rows to {dst}\n')


if __name__ == '__main__':
    main(sys.argv)
