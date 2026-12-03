"""The E5 instruments this archive may decide with, each pinned exactly and carrying its own measured bound.

An instrument is everything that can move an E5 verdict: the frame window's FFmpeg (swscale picks its SIMD path by
CPU features, so a different CPU generation is a different instrument), e5win, the rule source, the Python that runs
the classifier, and the platform. Each registered instrument was measured on the E5 labelled set (414 skips, 47
controls) with the rule in e5.screen(); its counts and per-join bound are its own, never pooled or swapped.

Mooney's ruling, 2026-12-02: "Cloud-built units carry their own measured bound: 0.081730% (90/414 skips joined, 37/47
controls), recorded per unit together with the instrument id. Mac-built units keep 0.080094% (88/414, 37/47)."
Condition (c): "The droplet instrument is pinned EXACTLY. Any change means a re-measure before staging."
The Mac instrument (Homebrew ffmpeg 9.0.2_1) reproduced <=88/414 and >=37/47 in its reviewed completed re-measure.

A worker computes fingerprint() at every unit start and refuses to run unless it equals a registered fingerprint.
e5win is e5win.go beside this file built as cmd/e5win in the v85r producer module (git tree a6b19f73, identical at
52b630da), go1.27.3: the darwin binary is the one E5 was measured with, the linux one build-e5win.sh's reproducible
build of the same source. Each bound records its counts, its Clopper-Pearson components and its prevalence source.
"""
from __future__ import annotations

import enum
import hashlib
import platform
import shutil
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from pins import sha256_file  # noqa: E402


class Instrument(enum.Enum):
    DROPLET_X86_20261202 = 'droplet-x86-20261202'
    MAC_HOMEBREW_9_0_2_1 = 'mac-homebrew-9.0.2_1'


FIELDS = ('platform', 'python', 'cpu_model', 'cpu_features_sha256',
          'ffmpeg_sha256', 'ffprobe_sha256', 'e5win_sha256', 'e5_sha256')
E5_SHA256 = 'ab866d373cf6f522920cc30dae7d5a333cedcda4746593c048ebbf10933c6018'
PREVALENCE_UPPER_PCT = 0.214764
PREVALENCE_SOURCE = 'approved fleet 95% upper skip prevalence (PLAN.md 337: no per-stream denominator)'
RULE = 'this rule (e5.screen: join = nomination; overlap and unknown split, Mooney b2) on all 414 skips and 47 controls'
NOMINATION = 'reference: the approved pooled method (join = nomination, PLAN.md 337) measured on this instrument'

REGISTRY = {
    Instrument.DROPLET_X86_20261202: dict(
        fingerprint=dict(
            platform='Linux-x86_64', python='3.12.3',
            cpu_model='DO-Premium-AMD family 23 model 49 stepping 0',
            cpu_features_sha256='e66fd145f4ad4e33886cbd4c745b5cc0ccbd91280c05f53de9b435a700512c85',
            ffmpeg_sha256='eab722b24d599876819f89f503cc142b39a096a971d7d7913a0282b0484b9d5e',
            ffprobe_sha256='95cda0f6de6e2d0c48cc2afe24e8ef9bcb8b4ffc5897af77158b1a59b303a97a',
            e5win_sha256='a0970a02166e48e179e69a9f7ce17ede1575b73027e411424d394d6e9ac58f99',
            e5_sha256=E5_SHA256),
        provenance='DigitalOcean s-8vcpu-16gb-amd, nyc1, image 255376831 (ubuntu-24-04-x64, created 2026-11-19); '
                   'FFmpeg N-126239-g88ae625e69-20260821 at /opt/collate/bin (cloud-init); measured on ke-stitch-4',
        measurement='E5 labelled set re-measured 2026-12-02 on ke-stitch-4 with the unchanged runcls harness, every '
                    'source verified by SHA-256: testdata/e5-droplet-x86-20261202-labelled.tsv',
        labelled='testdata/e5-droplet-x86-20261202-labelled.tsv',
        rule_bound=dict(method=RULE, skips_joined=90, skips=414, controls_joined=37, controls=47,
                        skip_cp95_upper_pct=25.3403, control_cp95_lower_pct=66.5873, per_join_upper_pct=0.08173),
        nomination_bound=dict(method=NOMINATION, skips_joined=104, skips=414, controls_joined=46, controls=47,
                              skip_cp95_upper_pct=28.8742, control_cp95_lower_pct=90.2999, per_join_upper_pct=0.068673)),
    Instrument.MAC_HOMEBREW_9_0_2_1: dict(
        fingerprint=dict(
            platform='Darwin-arm64', python='3.15.2', cpu_model='Apple M1',
            cpu_features_sha256='d28a751d6a5736ba9b0459d9dc20d11cbd76d3737d2e6c8eb04a579eec69a6f1',
            ffmpeg_sha256='768609fb3f463ff9272bebac61478515f19e43c5343b0c60dde2e6230c40013e',
            ffprobe_sha256='b8d6a076993f4269f71ed090af524093d38a810d4481b38bc9bc1853d91b4612',
            e5win_sha256='c4dcd75b0cc37539fc39239803519b320c16566141db1e7bf2f36a1ba5083b6d',
            e5_sha256=E5_SHA256),
        provenance='Sunny, Apple M1, Homebrew FFmpeg 9.0.2_1, Python 3.15.2',
        measurement='E5 labelled set re-measured 2026-12-02/03 on Sunny with unchanged runcls harness, every source '
                    'verified by SHA-256. Original 461-row run FAIL retained (ctrl-407-001 import race); independent '
                    'review accepted exactly one binding diagnostic repeat on the same pinned instrument and inputs, '
                    '460 good rows unchanged byte-for-byte, completed 461 rows zero errors, identical to measured '
                    'reference. Completed rows SHA-256 d4f289c29e822c2c4eaf54be01c150aba47c3ed4f9d911e44ada4a9e89527907; '
                    'original failed rows SHA-256 789ced9e89655eeda8641fb611e3433ec3584985c2863b49491fb6ce33331399; '
                    'diagnostic receipt SHA-256 59fb38321559e9c13f745d792db41578eb126297993b156f92b56099fddb70ec; '
                    'testdata/e5-mac-homebrew-9.0.2_1-labelled.tsv',
        labelled='testdata/e5-mac-homebrew-9.0.2_1-labelled.tsv',
        rule_bound=dict(method=RULE, skips_joined=88, skips=414, controls_joined=37, controls=47,
                        skip_cp95_upper_pct=24.8329, control_cp95_lower_pct=66.5873, per_join_upper_pct=0.080094),
        nomination_bound=dict(method=NOMINATION, skips_joined=102, skips=414, controls_joined=46, controls=47,
                              skip_cp95_upper_pct=28.3712, control_cp95_lower_pct=90.2999, per_join_upper_pct=0.067476)),
}


class Unregistered(Exception):
    """This machine is no registered instrument: it must not decide a seam."""


def cpu() -> tuple:
    """(model, SHA-256 of its feature set). Linux: /proc/cpuinfo model name, family, model, stepping and the flags
    of every processor; macOS: the brand string and every hw.optional sysctl."""
    if platform.system() == 'Linux':
        rows = [line.split(':', 1) for line in Path('/proc/cpuinfo').read_text().splitlines() if ':' in line]
        info = {}
        for k, v in rows:
            info.setdefault(k.strip(), set()).add(v.strip())
        one = lambda k: (lambda vs: vs.pop() if len(vs) == 1 else '|'.join(sorted(vs)))(set(info[k]))
        flags = sorted({f for v in info['flags'] for f in v.split()})
        return (f'{one("model name")} family {one("cpu family")} model {one("model")} stepping {one("stepping")}',
                hashlib.sha256(' '.join(flags).encode()).hexdigest())
    sysctl = lambda *a: subprocess.run(['/usr/sbin/sysctl', *a], capture_output=True, text=True, check=True).stdout
    features = sorted(sysctl('hw.optional').splitlines())
    return sysctl('-n', 'machdep.cpu.brand_string').strip(), hashlib.sha256('\n'.join(features).encode()).hexdigest()


def fingerprint(ffmpeg: str, ffprobe: str, e5win, e5_source) -> dict:
    """This machine as an E5 instrument; ffmpeg and ffprobe are what the pipeline runs (a path, or a name on PATH)."""
    ffmpeg, ffprobe = (shutil.which(t) or t for t in (ffmpeg, ffprobe))
    model, features = cpu()
    return dict(platform=f'{platform.system()}-{platform.machine()}', python=platform.python_version(),
                cpu_model=model, cpu_features_sha256=features, ffmpeg_sha256=sha256_file(ffmpeg),
                ffprobe_sha256=sha256_file(ffprobe), e5win_sha256=sha256_file(e5win), e5_sha256=sha256_file(e5_source))


def identify(fp: dict) -> Instrument:
    """The registered instrument this fingerprint is, exactly; anything else is refused."""
    for inst, entry in REGISTRY.items():
        if {k: fp.get(k) for k in FIELDS} == entry['fingerprint']:
            return inst
    raise Unregistered(f'no registered E5 instrument has fingerprint {fp}')


def record(inst: Instrument) -> dict:
    """What a receipt and a proof carry: the instrument's id, pinned fingerprint, measurement and its own bounds."""
    return dict(id=inst.value, prevalence_upper_pct=PREVALENCE_UPPER_PCT, prevalence_source=PREVALENCE_SOURCE,
                **REGISTRY[inst])
