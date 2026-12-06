-- DB protect sets for r2prune plan/delete (--db-protect). Read-only:
-- psql -XqAt -v ON_ERROR_STOP=1 -f protect.sql > protect-db.tsv
COPY (SELECT 'page_link',object_key FROM delivery_keep_holds WHERE bucket='stoarama') TO STDOUT;
COPY (SELECT 'stitch_input_hold',object_key FROM nas_stitch_r2_input_holds WHERE bucket='stoarama' AND released_at IS NULL) TO STDOUT;
COPY (SELECT 'nas_copy_pending',item->>'object_key' FROM nas_r2_copy_items WHERE item->>'bucket'='stoarama' AND (state<>'verified' OR blocked_reason<>'')) TO STDOUT;
COPY (SELECT 'nas_restore_pending',k FROM nas_restore_requests r CROSS JOIN LATERAL (VALUES (r.object_key),(r.source_object_key)) v(k) WHERE r.state IN ('pending','leased') AND coalesce(k,'')<>'') TO STDOUT;
COPY (SELECT 'nas_restore_pending',c.object_key FROM nas_restore_requests r JOIN recording_clips c ON c.id=r.clip_id WHERE r.state IN ('pending','leased') AND c.bucket='stoarama') TO STDOUT;
COPY (SELECT 'nas_incident',object_key FROM nas_cleanup_incident_roster WHERE bucket='stoarama') TO STDOUT;
COPY (SELECT 'nas_incident',c.object_key FROM nas_cleanup_incident_sources i JOIN recording_clips c ON c.id=i.clip_id WHERE c.bucket='stoarama') TO STDOUT;
COPY (SELECT 'nas_incident',c.object_key FROM nas_cleanup_incident_files i JOIN recording_clips c ON i.kind='raw' AND c.id=i.source_id WHERE c.bucket='stoarama') TO STDOUT;
COPY (SELECT 'nas_incident',o.object_key FROM nas_cleanup_incident_files i JOIN recording_collation_outputs o ON i.kind='collated' AND o.id=i.source_id) TO STDOUT;
-- Cleanup holds start from the file, so the wire's key filter reaches the object_key indexes. A raw file is held when a
-- plan reserves it (nas_cleanup_file_reserved, the GIN-probed nas_cleanup_reserved_files rule), when an unretired plan
-- holds its clip, or when a plan holding its clip has an issued delete; a collated output when a plan reserves it. No
-- arm has an OR, so Postgres can probe per key for a batch and join whole for the export. Same rows as the held-first form.
COPY (SELECT 'nas_cleanup_hold',c.object_key FROM recording_clips c WHERE c.bucket='stoarama' AND nas_cleanup_file_reserved('raw',c.id)
 UNION SELECT 'nas_cleanup_hold',c.object_key FROM recording_clips c WHERE c.bucket='stoarama' AND EXISTS(SELECT 1 FROM nas_cleanup_source_holds h
 JOIN nas_cleanup_plans p ON p.id=h.plan_id WHERE h.clip_id=c.id AND p.mode<>'retired')
 UNION SELECT 'nas_cleanup_hold',c.object_key FROM recording_clips c WHERE c.bucket='stoarama' AND EXISTS(SELECT 1 FROM nas_cleanup_source_holds h
 JOIN nas_cleanup_items i ON i.plan_id=h.plan_id WHERE h.clip_id=c.id AND (i.delete_ever_issued OR i.state IN ('delete_issued','unverified','media_deleted_sidecar_failed')))
 UNION SELECT 'nas_cleanup_hold',o.object_key FROM recording_collation_outputs o WHERE nas_cleanup_file_reserved('collated',o.id)) TO STDOUT;
COPY (SELECT 'owner_keep_prefix',prefix FROM r2_owner_keep_prefixes WHERE bucket='stoarama') TO STDOUT;
COPY (SELECT 'page_exempt',x.object_key FROM r2_delivery_exemptions x WHERE x.bucket='stoarama' AND r2_delivery_exempt(x.bucket,x.object_key)) TO STDOUT;

-- Exact immutable repair recovery holds; sentinel is absent until the full pin is installed, closed and drained.
COPY (SELECT 'owner_keep_key',repaired_key FROM repair_recovery_scope WHERE bucket='stoarama' ORDER BY repaired_key COLLATE "C") TO STDOUT;
COPY (SELECT 'owner_keep_scope',repair_recovery_manifest_pin()||':'||count(*)::text FROM repair_recovery_scope WHERE bucket='stoarama'
 HAVING count(*)=5037 AND EXISTS(SELECT 1 FROM repair_recovery_closed)
 AND NOT EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id IS NOT NULL AND completed_at IS NULL)) TO STDOUT;

-- Existing permanent R2 survivor reservations hold independently of all policy picks.
COPY (SELECT 'r2_survivor_key',location FROM storage_survivor_reservations WHERE store='r2' AND bucket='stoarama' ORDER BY location COLLATE "C") TO STDOUT;
