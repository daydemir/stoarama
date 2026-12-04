package api

import (
	"context"
	"fmt"
	"path"

	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
)

// NASKEExactScopeDay is the result of running the normal day check on the
// exact scoped names. The dry-run has no permit, plan or receipt side effects.
type NASKEExactScopeDay struct {
	StreamID int64  `json:"stream_id"`
	Dir      string `json:"relative_dir"`
	Date     string `json:"local_date"`
	Clips    int64  `json:"clips"`
	Bytes    int64  `json:"media_bytes"`
	Sidecars int64  `json:"sidecar_bytes"`
	Refusal  string `json:"refusal,omitempty"`
}

type NASKEExactScopeReport struct {
	Days          []NASKEExactScopeDay `json:"days"`
	EligibleDays  int                  `json:"eligible_days"`
	EligibleClips int64                `json:"eligible_clips"`
	EligibleBytes int64                `json:"eligible_media_bytes"`
	SidecarBytes  int64                `json:"eligible_sidecar_bytes"`
	PilotUnits    int64                `json:"pilot_units_remaining"`
	PilotBytes    int64                `json:"pilot_bytes_remaining"`
}

// NASKEExactScopeDryRun reads the scope inside the caller's uncommitted
// import and executes the real server's admission check (with an empty proof
// phase, so no receipts). The caller owns rollback or a separately approved
// import. No alternative custody or inventory predicate is used here.
func NASKEExactScopeDryRun(ctx context.Context, tx pgx.Tx, store *r2.Client) (NASKEExactScopeReport, error) {
	var report NASKEExactScopeReport
	loaded, err := cleanupDayGSSRoster(ctx, tx)
	if err != nil || !loaded {
		return report, fmt.Errorf("scope dry-run requires a completed GSS roster")
	}
	// Preview observes maintenance in its pinned snapshot; it must not
	// hold the singleton lock through a lengthy noncommitting HEAD pass.
	var maintenance bool
	if err := tx.QueryRow(ctx, `SELECT active FROM nas_cleanup_maintenance WHERE singleton`).Scan(&maintenance); err != nil || maintenance {
		return report, fmt.Errorf("scope dry-run maintenance gate unavailable or active")
	}
	rows, err := tx.Query(ctx, `SELECT stream_id,to_char(local_date,'YYYY-MM-DD'),relative_path,size_bytes
 FROM nas_cleanup_ke_source_scope ORDER BY stream_id,local_date,regexp_replace(relative_path,'/[^/]+$',''),relative_path COLLATE "C"`)
	if err != nil {
		return report, err
	}
	var units []nasCleanupDayUnit
	for rows.Next() {
		var stream, size int64
		var date, relative string
		if err := rows.Scan(&stream, &date, &relative, &size); err != nil {
			rows.Close()
			return report, err
		}
		dir, name := path.Dir(relative), path.Base(relative)
		if len(units) == 0 || units[len(units)-1].StreamID != stream ||
			units[len(units)-1].LocalDate != date || units[len(units)-1].RelativeDir != dir {
			units = append(units, nasCleanupDayUnit{StreamID: stream, LocalDate: date, RelativeDir: dir})
		}
		unit := &units[len(units)-1]
		unit.Files++
		unit.Bytes += size
		unit.Names = append(unit.Names, nasCleanupDayName{Name: name, SizeBytes: size})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return report, err
	}
	report.PilotUnits, report.PilotBytes, err = cleanupDayPilotBalance(ctx, tx)
	if err != nil {
		return report, err
	}
	for _, u := range units {
		d := NASKEExactScopeDay{StreamID: u.StreamID, Dir: u.RelativeDir, Date: u.LocalDate, Clips: u.Files, Bytes: u.Bytes}
		var claimed bool
		err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_day_units
 WHERE relative_dir=$1 AND local_date=$2::date AND state IN ('pending','permitted'))`, u.RelativeDir, u.LocalDate).Scan(&claimed)
		if err != nil {
			return report, err
		}
		if claimed {
			d.Refusal = "directory-day already claimed by a live unit"
		} else {
			entries, _, err := cleanupDayCheck(ctx, tx, u, store, cleanupDayGSSProof{})
			switch {
			case err != nil && cleanupDayTransient(err):
				return report, fmt.Errorf("scope dry-run incomplete: %w", err)
			case err != nil:
				d.Refusal = err.Error()
			default:
				files, bytes := cleanupDayMedia(entries)
				if files != u.Files || bytes != u.Bytes {
					d.Refusal = fmt.Sprintf("catalogued NAS media is %d clips, %d bytes; roster differs", files, bytes)
				} else {
					for _, entry := range entries {
						if entry.Sidecar {
							d.Sidecars += entry.SizeBytes
						}
					}
				}
			}
		}
		if d.Refusal == "" {
			report.EligibleDays++
			report.EligibleClips += d.Clips
			report.EligibleBytes += d.Bytes
			report.SidecarBytes += d.Sidecars
		}
		report.Days = append(report.Days, d)
	}
	return report, nil
}
