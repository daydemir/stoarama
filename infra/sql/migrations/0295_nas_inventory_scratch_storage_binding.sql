-- Carry nonce-bound storage evidence forward to the inventory-scratch release.
--
-- This is a forward, idempotent restatement of the whole admitted set rather
-- than an edit of 0270/0278: `MigrateUp` applies unrecorded files in sorted
-- filename order and skips recorded ones, so a file that already ran on
-- production (0270, 0278) can never pick up a new literal. The sibling
-- live-window branch (#707) restates this same constraint in 0293, which sorts
-- before this file; whichever branch merges first, the later-sorting superset
-- is the last word and neither label is dropped.
--
-- Only the admitted-literal set changes. The nonce/budget contract, the empty
-- value and every existing release are unchanged.
ALTER TABLE connections DROP CONSTRAINT connections_nas_storage_client_version_check,
 ADD CONSTRAINT connections_nas_storage_client_version_check
 CHECK(nas_storage_client_version IN ('','r2-copy-v5','r2-copy-v6','r2-copy-v7-certified-stitch','r2-copy-v8-low-memory','r2-copy-v8-low-memory-cleanup','r2-copy-v8-keep20-cleanup','r2-copy-v8-fast-copy','r2-copy-v8-tunable-copy','r2-copy-v8-tunable-day','r2-copy-v8-tunable-modes','r2-copy-v8-ke-day','r2-copy-v8-output-restore','r2-copy-v8-inventory','r2-copy-v8-inventory-receipt','r2-copy-v8-inventory-verify-only','r2-copy-v8-inventory-scratch','r2-copy-v8-live-window-day'));
