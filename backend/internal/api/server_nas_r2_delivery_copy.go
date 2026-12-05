package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

// The catalogue path is relative to the joined root for collated output, and
// relative to the batch directory for legacy joined output. Neither route may
// use a served display name or a digest-derived destination.
func nasR2DeliveryCopyKind(k NASR2CopyKind) bool {
	return k == NASR2CopyCollated || k == NASR2CopyJoined || k == NASR2CopyServed
}

func validNASR2DeliveryCopy(i NASR2CopyItem) bool {
	if i.SizeBytes > nasR2FastCopyMaxFile || i.Bucket == "" {
		return false
	}
	if i.Kind == NASR2CopyServed {
		return validNASR2ServedCopy(i)
	}
	if !strings.HasPrefix(i.ObjectKey, "joined/") || !strings.HasSuffix(i.ObjectKey, "/objects/"+i.SHA256+".mp4") {
		return false
	}
	rel, ok := strings.CutPrefix(i.RelativePath, "joined/")
	if !ok {
		return false
	}
	if i.Kind == NASR2CopyCollated {
		return ValidCollatedNASPath(rel)
	}
	batch, rel, ok := strings.Cut(rel, "/")
	return ok && batch != "" && strings.HasPrefix(i.ObjectKey, "joined/"+batch+"/objects/") && strings.HasSuffix(rel, ".mp4") && validNASRelativePath(rel)
}

// A delivery copy is a separate custody class, not a raw clip or a certified
// Durham staging output. Legacy media must be sealed and published, with
// immutable catalogue membership; it cannot mint a joined protocol ACK.
func loadNASR2DeliveryCopySource(ctx context.Context, tx pgx.Tx, i NASR2CopyItem, timezone string) (json.RawMessage, error) {
	var sourceSQL string
	switch i.Kind {
	case NASR2CopyCollated:
		sourceSQL = `SELECT h.recording_id,r.stream_id,o.object_key,'joined/'||o.nas_relative_path,
 o.size_bytes,o.sha256,o.start_at,o.end_at,coalesce(nullif(s.local_timezone,''),r.cron_timezone,''),
 o.source_clip_ids
 FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.id=o.collation_hour_id
 JOIN recordings r ON r.id=h.recording_id LEFT JOIN streams s ON s.id=r.stream_id
 WHERE o.id=$1 AND r.account_id=47 AND r.delivery='nas_pull' AND o.r2_verified_at IS NOT NULL
 AND NOT EXISTS(SELECT 1 FROM recording_collation_hours newer WHERE newer.recording_id=h.recording_id
 AND newer.local_date=h.local_date AND newer.delivery_hour=h.delivery_hour AND newer.generation>h.generation)
 AND nas_delivery_allowed(13,'collated',o.id)`
	case NASR2CopyJoined:
		// Keep Everything is excluded from the ordinary joined feed (0245/0291),
		// not from exact R2-to-NAS custody. Only the active fenced copy lane
		// may admit sealed KE media in the live Best-14 ±3 window. The immutable
		// stream flag chooses the branch even when its live ledger is absent.
		sourceSQL = `SELECT h.recording_id,r.stream_id,a.object_key,'joined/'||a.batch_id||'/'||a.relative_path,
 a.expected_size_bytes,a.expected_sha256,h.scheduled_start_at,h.scheduled_end_at,coalesce(nullif(s.local_timezone,''),r.cron_timezone,''),
 ARRAY(SELECT js.clip_id FROM recording_joined_media_sources ms JOIN recording_joined_sources js ON js.id=ms.source_id
 WHERE ms.artifact_id=a.id ORDER BY ms.ordinal)
 FROM recording_joined_artifacts a JOIN recording_joined_hours h ON h.id=a.hour_record_id
 JOIN recordings r ON r.id=h.recording_id LEFT JOIN streams s ON s.id=r.stream_id
 WHERE a.id=$1 AND a.account_id=47 AND a.connection_id=13 AND r.account_id=47 AND r.delivery='nas_pull'
 AND a.artifact_kind='media' AND h.state='sealed' AND a.published_at IS NOT NULL AND coalesce(a.etag,'')<>''
 AND a.version_id IS NOT NULL
 AND CASE WHEN EXISTS(SELECT 1 FROM nas_media_keep20_windows w WHERE w.stream_id=r.stream_id AND w.keep_everything)
  THEN EXISTS(SELECT 1 FROM nas_delivery_retirement_fences WHERE connection_id=13)
   AND EXISTS(SELECT 1 FROM nas_media_keep20_epoch WHERE connection_id=13)
   AND nas_media_keep20_pinned_span(r.stream_id,coalesce(nullif(s.local_timezone,''),r.cron_timezone,''),
    h.scheduled_start_at,h.scheduled_end_at)=1
   AND NOT EXISTS(SELECT 1 FROM ke_v3_custody k JOIN ke_v3_retire_attempts t ON t.custody_id=k.id WHERE k.object_key=a.object_key)
  ELSE nas_delivery_allowed(13,'joined',a.id) END`
	case NASR2CopyServed:
		sourceSQL = nasR2ServedCopySourceSQL
	default:
		return nil, errNASR2CopySourceIdentity
	}
	// Match every immutable field and apply the same exact-key reservation and
	// cleanup hold vetoes as raw copy. A source outside the live window has
	// already been rejected by the caller. A per-file cleanup reservation vetoes
	// the copy unless its only reservations are deletions the NAS confirmed in a
	// retired plan: the file is gone, and the keep window has since moved over it
	// (Mooney, 2026-12-02: 488 in-window collated outputs keep-28 cleanup deleted
	// on Nov 14/16 must return to the NAS before R2 may drop them). A live plan,
	// an unconfirmed deletion or a missing item row still vetoes. An R2
	// retirement vetoes too, unless a full R2 read-back after it proved this
	// exact object (key, size, sha256) back in place (0311).
	var exact bool
	err := tx.QueryRow(ctx, `WITH source AS (`+sourceSQL+`)
 SELECT EXISTS(SELECT 1 FROM source x(recording_id,stream_id,object_key,relative_path,size_bytes,sha256,start_at,end_at,timezone,members)
 WHERE x.recording_id=$2 AND x.stream_id=$3 AND x.object_key=$4 AND x.relative_path=$5
 AND x.size_bytes=$6 AND x.sha256=$7 AND x.start_at=$8 AND x.end_at=$9 AND x.timezone=$10
 AND cardinality(x.members)>0
 AND NOT EXISTS(SELECT 1 FROM unnest(x.members) member(id) LEFT JOIN recording_clips c ON c.id=member.id
 WHERE c.id IS NULL OR c.recording_id<>x.recording_id)
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_plans p CROSS JOIN LATERAL jsonb_array_elements(p.manifest) WITH ORDINALITY e(value,n)
 LEFT JOIN nas_cleanup_items ci ON ci.plan_id=p.id AND ci.ordinal=e.n
 WHERE nas_cleanup_manifest_keys(p.manifest) @> ARRAY[$11||':'||$1::text] AND e.value->>'kind'=$11 AND (e.value->>'source_id')::bigint=$1
 AND (p.mode<>'retired' OR ci.id IS NULL OR (ci.delete_ever_issued AND ci.state<>'deleted')))
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_incident_roster i WHERE (i.kind=$11 AND i.source_id=$1) OR (i.bucket=$12 AND i.object_key=$4))
 AND NOT EXISTS(SELECT 1 FROM r2_retirement_reservations t WHERE (t.kind=$11 AND t.source_id=$1) OR (t.bucket=$12 AND t.object_key=$4))
 AND NOT EXISTS(SELECT 1 FROM r2_object_retirements t WHERE ((t.kind=$11 AND t.source_id=$1) OR (t.bucket=$12 AND t.object_key=$4))
 AND NOT EXISTS(SELECT 1 FROM r2_retirement_restorations rr WHERE rr.retirement_id=t.id AND rr.verified_at>t.retired_at
 AND t.kind=$11 AND t.source_id=$1 AND t.bucket=$12 AND t.object_key=$4 AND t.size_bytes=$6 AND t.sha256=$7))
 AND NOT EXISTS(SELECT 1 FROM nas_r2_copy_items q WHERE q.connection_id=13 AND q.item->>'relative_path'=$5
 AND (q.kind<>$11 OR q.source_id<>$1)))`, i.SourceID, i.RecordingID, i.StreamID, i.ObjectKey, i.RelativePath, i.SizeBytes, i.SHA256, i.StartAt, i.EndAt, timezone, i.Kind, i.Bucket).Scan(&exact)
	if err != nil {
		return nil, &NASR2CopySourceReadError{Err: err}
	}
	if !exact {
		return nil, fmt.Errorf("%w: delivery source changed, held, retired or ambiguous", errNASR2CopySourceIdentity)
	}
	return json.Marshal(map[string]any{"clip_id": i.SourceID, "recording_id": i.RecordingID, "relative_path": i.RelativePath, "sha256": i.SHA256, "size_bytes": i.SizeBytes})
}

func validNASR2DeliveryReceipt(i NASR2CopyItem, receipt *nasR2StitchReceipt) bool {
	return receipt != nil && receipt.Fsynced && receipt.RelativePath == i.RelativePath && receipt.SHA == i.SHA256 &&
		receipt.Bytes == i.SizeBytes && receipt.Identity[0] == receipt.Bytes && receipt.Identity[1] > 0 &&
		receipt.Identity[2] > 0 && receipt.Identity[3] > 0 && receipt.Identity[4] >= 0
}

func finishNASR2DeliveryCopy(ctx context.Context, tx pgx.Tx, t nasR2CopyTask, result nasR2FastCopyResult) error {
	receipt := result.DeliveryReceipt
	if !validNASR2DeliveryReceipt(t.Item, receipt) {
		return errors.New("exact durable delivery readback required")
	}
	body, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	// Use the normal queue's counters, but store independent delivery evidence.
	// No raw inventory, joined acknowledgement, or raw release is fabricated.
	if err = finishNASR2RawCopy(ctx, tx, t, nasR2CopyControl{Completion: result.Completion, DownloadedBytes: result.DownloadedBytes, CommittedBytes: result.CommittedBytes}, true); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE nas_r2_copy_items SET delivery_receipt=$2 WHERE id=$1`, t.ID, string(body))
	return err
}
