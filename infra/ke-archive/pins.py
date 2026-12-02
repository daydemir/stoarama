"""The shipped code this pipeline runs unchanged, pinned by SHA-256.

Every hash equals the tree that measured E5 (gss-delivery/false-join-e5-20261130)
and built the staged 428/431/349 units. `load()` refuses to import anything when
a byte differs, so a classifier or builder edit can never ride in silently.
"""
from __future__ import annotations

import hashlib
import importlib.util
import platform
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GSS = ROOT / 'backend/scripts/gss'
V85R = ROOT / 'clients/nas-pull/v85r'

FILES = {
    # continuity_join builder and every module and data file it reads at import.
    'backend/scripts/gss/continuity_join.py': 'cc757dc17f471e36ddd3b1bd52bfe6056b01f39664ee7651a49135a32a6c856d',
    'backend/scripts/gss/best14_ledger.py': 'bfd8b0fb3fee11fcf7f03260a41e8ff5d6073a7da4be09faf7f7357c15076938',
    'backend/scripts/gss/build_generation.py': '700c34b3b4ba2e027f6a286ac69edefb745262afc9b3c903ed0cd034f77fbd4a',
    'backend/scripts/gss/delivery_naming.py': '8750207474d80a47195e313942969e296ed048268fd2f03c0d9730f022393b8c',
    'backend/scripts/gss/assembly-veto.tsv': 'f52c76f7940e936b93a27691625a6380900d4e34e3e50cb02d1f029f7483e7b0',
    'backend/scripts/gss/clock-profiles.tsv': 'f74ed896060ec2cb9f99ca27af5eae8304374c3fc7e6ee7d0c9fd63ec70d06ef',
    # E5: the V85r production adapter, its veto inventories and the frozen policy tree.
    'clients/nas-pull/v85r/runner.py': '77c8e08bcdc1c50f75d26f7f474c8211b3eccbce58794504d5334712c394270e',
    'clients/nas-pull/v85r/source71.json': '361336c4c2a17b6b5ec8849bce67f9ac5a55286bf3d154fdd4b898d6aec38ed0',
    'clients/nas-pull/v85r/human12.json': '8fa1e3c98965de987c380d9261fb0c8e1d91947443ada4c3469cab43fcd311ff',
    'clients/nas-pull/v85r/visual6.json': 'aecd2ef24814c0b457e78af0806ee2127893df40bbe1e4a467a7619294ce055e',
    'clients/nas-pull/v85r/policy/v85-experiment-20261010/classifier-source/classifier85.py': '027340b91d5518e08dcf76d4cbb0534226ddb786008fef1d09af7a18582362c7',
    'clients/nas-pull/v85r/policy/v85-experiment-20261010/classifier-source/classifier85_reject_only_v2.py': 'a24b6014953d1d962fa55c569a834adbc5b638bf7c61f00f977164a18205cad3',
    'clients/nas-pull/v85r/policy/v85-experiment-20261010/classifier-source/classifier85_successor.py': '5da19896f8b5852fc5404bc2295c738e6f2cb490cf607eef7803eaf9a6ac6a39',
    'clients/nas-pull/v85r/policy/v89-experiment-20261009/dependencies/experimental-49/classifier49.py': '8d453c6abe4f7560ecea55b9a2cbf3044340591273e16bf5063d22070b6d050a',
    'clients/nas-pull/v85r/policy/v89-experiment-20261009/dependencies/experimental-59/classifier59.py': '3d1d1a05740c57030c0374204a6bfd335a375445dac108b5ee9a43c390118abb',
    'clients/nas-pull/v85r/policy/v89-experiment-20261009/dependencies/experimental-59/revision-b/classifier59_revision_b.py': '0edfb031077a5e4620f0b793e4420fda20ab067a354aae8e864f5af5f20126cf',
    'clients/nas-pull/v85r/policy/v89-experiment-20261009/dependencies/experimental-69/classifier69.py': '7c56d598d5a4595081a56d96669611b3c6de6f364c5426f2640d1b62f261d2e3',
    'clients/nas-pull/v85r/policy/v89-experiment-20261009/dependencies/experimental-79/classifier79.py': 'd79c05e1c13f502ef09feffbc2324cf07596b438f5d4622bd5b4bf262445ced6',
    'clients/nas-pull/v85r/policy/v89-experiment-20261009/dependencies/experimental-89/revision-j/classifier89_revision_j.py': 'b1aa7c3ab9738fb1e4fe72b2066f19eddc748fde38456b199cca524f838ddc3c',
    'clients/nas-pull/v85r/policy/v89-experiment-20261009/dependencies/experimental-89/revision-k/classifier89_revision_k.py': '947277fa0a96e679e0a8122c8f135c9cc38b5b35b281a7805271a32009184837',
    'clients/nas-pull/v85r/policy/v89-experiment-20261009/dependencies/experimental-punta-v7999/v7p999_one_sided_tail_frontier_review.py': '10bf837b8714d4eab6d7e2c7d60ef21e09983a76fe3aecd3af248dfc68f2c166',
    'clients/nas-pull/v85r/policy/v89-experiment-20261009/dependencies/v7p99-rules/v7p99_one_sided_tail3_review.py': 'b5987e031cc48ebaf522bbfe8f58186a8bfa158433213c682f3a3cf95e5f7133',
}

# The measured windowed producer: e5win.go beside this file as cmd/e5win in the v85r
# producer module (git tree a6b19f73, identical at 52b630da), go1.27.3. The darwin
# binary is the one E5 was measured with; the linux one is build-e5win.sh's
# reproducible build of the same source. Each is deployed beside its release.
E5WIN_SHA256 = {
    ('Darwin', 'arm64'): 'c4dcd75b0cc37539fc39239803519b320c16566141db1e7bf2f36a1ba5083b6d',
    ('Linux', 'x86_64'): 'a0970a02166e48e179e69a9f7ce17ede1575b73027e411424d394d6e9ac58f99',
}


def sha256_file(path) -> str:
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for block in iter(lambda: f.read(1 << 20), b''):
            h.update(block)
    return h.hexdigest()


def mismatches() -> list:
    return [rel for rel, want in sorted(FILES.items()) if sha256_file(ROOT / rel) != want]


def check_e5win(path) -> str:
    want = E5WIN_SHA256[(platform.system(), platform.machine())]
    if sha256_file(path) != want:
        raise SystemExit(f'{path}: e5win differs from the measured producer')
    return want


def _module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def load():
    """(continuity_join, v85r runner), imported only after every pin matches."""
    bad = mismatches()
    if bad:
        raise SystemExit('pinned shipped code differs: ' + ', '.join(bad))
    if str(GSS) not in sys.path:
        sys.path.insert(0, str(GSS))
    return _module('continuity_join', GSS / 'continuity_join.py'), _module('ke_v85r_runner', V85R / 'runner.py')
