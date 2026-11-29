# /usr/bin/python3 -I ops/jelly/r2prune/kbuild/build_lineage.py TSV COUNTS OUT
# Offline: turns the collation lineage export into r2prune's --lineage JSONL.
#
# The input is TSV with one row per source raw:
#   output_key <TAB> output_size <TAB> source_key <TAB> source_size
# COUNTS is TSV with one row per output, exported from the same DB read:
#   output_key <TAB> cardinality(recording_collation_outputs.source_clip_ids)
# Every output must have exactly that many distinct sources in TSV, and every
# COUNTS row must name an output in TSV: a dropped or extra input refuses.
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


def check_counts(lines, rows):
    want = {}
    for n, line in enumerate(lines, 1):
        if not line.strip():
            continue
        cols = line.rstrip('\n').split('\t')
        if len(cols) != 2 or not cols[0] or cols[0] != cols[0].strip():
            fail(f'counts line {n}: want output_key<TAB>count')
        try:
            count = int(cols[1])
        except ValueError:
            fail(f'counts line {n}: count {cols[1]!r} is not an integer')
        if count <= 0 or cols[0] in want:
            fail(f'counts line {n}: non-positive or repeated count for {cols[0]!r}')
        want[cols[0]] = count
    for key in sorted(set(want) | set(rows)):
        if key not in want:
            fail(f'{key!r}: no source_clip_ids count')
        if key not in rows:
            fail(f'{key!r}: counted but has no source rows')
        if len(rows[key]) != want[key]:
            fail(f'{key!r}: {len(rows[key])} sources, source_clip_ids has {want[key]}')


def render(rows, out_size):
    return ''.join(json.dumps({
        'key': key,
        'size': out_size[key],
        'sources': [{'key': s, 'size': rows[key][s]} for s in sorted(rows[key])],
    }, sort_keys=False) + '\n' for key in sorted(rows))


def main(argv):
    if len(argv) != 4:
        fail('usage: build_lineage.py TSV COUNTS OUT')
    src, counts, dst = argv[1], argv[2], argv[3]
    try:
        with open(src) as f:
            rows, out_size = parse_rows(f)
        with open(counts) as f:
            check_counts(f, rows)
    except OSError as e:
        fail(f'{e.filename}: {e}')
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
