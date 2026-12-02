package api

import "strings"

// Served copy puts on the NAS every file the live GSS delivery serves that has
// no usable catalogue route there: experimental repair outputs and clock
// pre-stitch batches have no collation or joined row, and a collated output a
// NAS cleanup plan already deleted keeps that plan's permanent reservation
// (0207), so its catalogue path is never copied again. Owner (Deniz,
// 2026-12-02): "fully stitched best 14 on NAS"; the NAS holds every served
// file by name and size before the website moves.
//
// Identity is the served registry the public delivery pins: one
// nas_r2_served_copy_sources row per R2 key, whose delivery_keep_holds row gives
// size, SHA-256, ETag and served path, and whose live or rollback roster
// (nas_cleanup_gss_source_outputs) gives the source clips. The interval is the
// span of those clips, so the keep-window authority applies exactly as for raw.
//
// The NAS path is joined/<batch>/<served path>, where <batch> is the R2 key's
// second component: a joined key's batch (joined/<batch>/objects/<sha>.mp4) or
// an experimental lane (experimental/<lane>/.../<sha>[.mp4|/<name>.mp4]). That
// is the legacy joined batch layout, and NAS cleanup, which only names
// catalogue paths, never names a served copy.

// nasR2ServedCopyBatch returns the NAS batch directory of a served R2 key that
// binds its SHA-256, or false when the key has no served route.
func nasR2ServedCopyBatch(key, sha string) (string, bool) {
	parts := strings.Split(key, "/")
	n := len(parts)
	switch {
	case n == 4 && parts[0] == "joined" && parts[2] == "objects" && parts[3] == sha+".mp4":
	case n >= 4 && parts[0] == "experimental" && strings.HasSuffix(parts[n-1], ".mp4") && (parts[n-1] == sha+".mp4" || parts[n-2] == sha):
	default:
		return "", false
	}
	return parts[1], nasR2ServedBatchName(parts[1])
}

// nasR2ServedBatchName is the client's legacy joined batch name contract.
func nasR2ServedBatchName(b string) bool {
	if b == "" || len(b) > 63 || b[0] == '-' {
		return false
	}
	for _, r := range b {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') {
			return false
		}
	}
	return true
}

// NASR2ServedCopyPath is the NAS destination of one served file.
func NASR2ServedCopyPath(key, sha, servedPath string) (string, bool) {
	batch, ok := nasR2ServedCopyBatch(key, sha)
	path := "joined/" + batch + "/" + servedPath
	return path, ok && strings.HasSuffix(servedPath, ".mp4") && validNASRelativePath(servedPath) && validNASRelativePath(path)
}

func validNASR2ServedCopy(i NASR2CopyItem) bool {
	batch, ok := nasR2ServedCopyBatch(i.ObjectKey, i.SHA256)
	served, under := strings.CutPrefix(i.RelativePath, "joined/"+batch+"/")
	if !ok || !under {
		return false
	}
	path, ok := NASR2ServedCopyPath(i.ObjectKey, i.SHA256, served)
	return ok && path == i.RelativePath
}

// nasR2ServedCopySourceSQL resolves one served source by ID ($1) for the shared
// exact-identity check in loadNASR2DeliveryCopySource. The file must still be
// served by the live or rollback generation (nas_copy_served_generations, 0306)
// at the hold's exact key and size, and its source clips must belong to the
// held recording. Anything else has changed and blocks the queue row.
const nasR2ServedCopySourceSQL = `SELECT h.recording_id,r.stream_id,h.object_key,
 'joined/'||split_part(h.object_key,'/',2)||'/'||h.relative_path,h.size_bytes,h.sha256,
 min(c.clip_start_at),max(c.clip_end_at),coalesce(nullif(s.local_timezone,''),r.cron_timezone,''),
 array_agg(DISTINCT o.clip_id ORDER BY o.clip_id)
 FROM nas_r2_served_copy_sources v
 JOIN delivery_keep_holds h ON h.bucket=v.bucket AND h.object_key=v.object_key
 JOIN nas_cleanup_gss_source_outputs o ON o.object_key=h.object_key AND o.size_bytes=h.size_bytes
  AND o.generation IN (SELECT nas_copy_served_generations())
 JOIN recording_clips c ON c.id=o.clip_id
 JOIN recordings r ON r.id=h.recording_id LEFT JOIN streams s ON s.id=r.stream_id
 WHERE v.id=$1 AND r.account_id=47 AND r.delivery='nas_pull' AND h.sha256<>'' AND h.relative_path<>''
 GROUP BY h.recording_id,r.stream_id,h.object_key,h.relative_path,h.size_bytes,h.sha256,s.local_timezone,r.cron_timezone`

// NASR2ServedCopyUnroutedSQL lists the live generation's served files with no
// usable catalogue route: no joined artifact, and no collated output except one
// a NAS cleanup plan reserved (0207). $1 is the configured R2 bucket.
const NASR2ServedCopyUnroutedSQL = `WITH live AS MATERIALIZED (
 SELECT DISTINCT o.object_key,o.size_bytes FROM nas_cleanup_gss_source_outputs o
 JOIN gss_public_generation_pin p ON p.singleton AND o.generation=p.generation)
SELECT h.bucket,h.object_key FROM live
 JOIN delivery_keep_holds h ON h.object_key=live.object_key AND h.size_bytes=live.size_bytes AND h.bucket=$1
 WHERE h.sha256<>'' AND h.relative_path<>''
 AND NOT EXISTS(SELECT 1 FROM recording_joined_artifacts a WHERE a.object_key=h.object_key)
 AND NOT EXISTS(SELECT 1 FROM recording_collation_outputs x WHERE x.object_key=h.object_key
  AND NOT nas_cleanup_file_reserved('collated',x.id))`

// NASR2ServedCopyAllocateSQL gives every unrouted served file a stable served
// source ID.
const NASR2ServedCopyAllocateSQL = `INSERT INTO nas_r2_served_copy_sources(bucket,object_key) ` + NASR2ServedCopyUnroutedSQL + ` ON CONFLICT DO NOTHING`

// NASR2FastCopyMaxFile is the largest object any fast-copy lease grants.
const NASR2FastCopyMaxFile = nasR2FastCopyMaxFile

// NASR2ServedCopyCandidatesSQL lists the live generation's allocated served
// files that have no served queue row yet, with the fields of a copy item:
// id, recording, stream, bucket, key, served path, size, SHA-256, start, end.
// $1 is the configured R2 bucket.
const NASR2ServedCopyCandidatesSQL = `SELECT v.id,h.recording_id,r.stream_id,h.bucket,h.object_key,h.relative_path,h.size_bytes,h.sha256,
 min(c.clip_start_at),max(c.clip_end_at)
 FROM nas_r2_served_copy_sources v
 JOIN delivery_keep_holds h ON h.bucket=v.bucket AND h.object_key=v.object_key
 JOIN gss_public_generation_pin p ON p.singleton
 JOIN nas_cleanup_gss_source_outputs o ON o.generation=p.generation AND o.object_key=h.object_key AND o.size_bytes=h.size_bytes
 JOIN recording_clips c ON c.id=o.clip_id
 JOIN recordings r ON r.id=h.recording_id
 WHERE v.bucket=$1 AND NOT EXISTS(SELECT 1 FROM nas_r2_copy_items q WHERE q.connection_id=13 AND q.kind='served' AND q.source_id=v.id)
 GROUP BY v.id,h.recording_id,r.stream_id,h.bucket,h.object_key,h.relative_path,h.size_bytes,h.sha256
 ORDER BY v.id`
