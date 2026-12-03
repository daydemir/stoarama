# E5 measurement harness v2 — serialized initialization

Canonical successor to the frozen 2026-11-30 E5 measurement harness.
Use this `runcls.py` for **future** reviewed measurements only. Do not
overwrite the old harness, prior measurements or pinned classifier code.
The existing KE archive controller does not use this file.

The frozen V85r runner temporarily remaps dependency paths by changing
process-global pathlib initialization. The old measurement harness
initialized separate classifier modules concurrently, so a thread could
restore the global remap while another was still importing. Sunny's
`ctrl-407-001` initially failed with a missing classifier79 import; a
controlled interleaving reproduced the exact failure. The successor locks
both shim setup and classifier import/restore, retains one module per
thread and lets setup failures abort the batch before per-seam scoring.
The classifier decision, media path and thresholds are unchanged.

## Assemble a future measurement

Create a new harness directory from the reviewed frozen support files in
`~/ke-archive/remeasure` (or the retained measurement records); copy **this**
`runcls.py` into it, not the historical one. The original support files have
these SHA-256s:

| file | SHA-256 |
|---|---|
| shim.py | 4293e0935bbb9f73d5a71d74130a5cadf795416a4d62935ea9e525e49fc36b71 |
| r2u.py | 2cf818bdb9dbd5bf6e79709a34b67760d1e9060458b117ae18e1611a7f3cb08d |
| instrument.py | 227c01a39a1bbecafb719edc979b92e2bb41317a99e868b963e0feae77da3bb7 |
| drive.py | cd6349dc4ad7d242ad391175900ee9c454d5d4ec1d9ae508b75b565deb51ba71 |
| compare.py | 054e12c8e7e3ba60fbf8f109953b05db52d850f655f2f85fef445b09fecf1007 |

Historical `runcls.py` SHA-256 a825980d317afa48008afc21224569ff366112d22264609e80aad7f1a8b980df
remains valid for the prior run. The successor has its own CODE digest;
record it and re-review the reference comparison on the intended
instrument before making any measurement claim. For Sunny, run the copied
driver with a new output file; its HERE-derived instrument and runcls paths
must select the new directory. Its jobs and scratch paths are historical:
keep jobs read-only, require empty disposable scratch and no other measurement,
and verify the new CODE before accepting any batch. The frozen droplet
driver instead hard-codes /root/remeasure; a droplet run needs separately
reviewed path assembly, not overwriting that historical directory. The
whole-batch/RC guard remains in force. Do not use a different classifier
or the historical standalone tool's direct-R2 path.

`test_measurement_init.py` exercises the real, hash-pinned runner offline
against a forced interleaving and verifies setup/import faults escape
before source reads. The candidate was also independently reviewed and
tested using the actual frozen support files on Python 3.9.6, 3.14.7, and
Sunny's 3.15.2. Run the regression on the intended instrument before a new
measurement. No active release or previous result is changed here.
