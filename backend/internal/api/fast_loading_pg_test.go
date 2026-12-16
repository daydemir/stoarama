package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestDashboardOverviewSegmentCountsAndSurveyLatest(t *testing.T) {
	s, pool, cleanup := testIdentityServer(t)
	defer cleanup()
	ctx := context.Background()

	var s1, s2, s3, sDeleted int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO streams(provider, external_id, name, slug, source_url, capture_type, capture_family, expected_fps, execution_class, tags)
		VALUES ('p', 'e1', 'Busy Plaza', 'busy-plaza', 'https://example.test/1.m3u8', 'hls', 'continuous_video', 30, 'video_live', ARRAY['FD'])
		RETURNING id
	`).Scan(&s1); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `
		INSERT INTO streams(provider, external_id, name, slug, source_url, capture_type, capture_family, expected_fps, execution_class, tags)
		VALUES ('p', 'e2', 'YouTube Cam', 'yt-cam', 'https://youtube.com/watch?v=abc', 'youtube_watch', 'continuous_video', 30, 'youtube_direct', ARRAY['FD'])
		RETURNING id
	`).Scan(&s2); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `
		INSERT INTO streams(provider, external_id, name, slug, source_url, capture_type, capture_family, expected_image_interval_sec, execution_class, tags)
		VALUES ('p', 'e3', 'Still Cam', 'still-cam', 'https://example.test/still.jpg', 'still_image', 'snapshot_image', 5, 'image_poll', ARRAY[]::text[])
		RETURNING id
	`).Scan(&s3); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `
		INSERT INTO streams(provider, external_id, name, slug, source_url, capture_type, capture_family, expected_fps, execution_class, deleted_at)
		VALUES ('p', 'e4', 'Deleted Cam', 'deleted-cam', 'https://example.test/del.m3u8', 'hls', 'continuous_video', 30, 'video_live', now())
		RETURNING id
	`).Scan(&sDeleted); err != nil {
		t.Fatal(err)
	}

	// Insert survey detections; trigger must populate stream_survey_latest.
	var f1, f2 int64
	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	if err := pool.QueryRow(ctx, `INSERT INTO frames(stream_id, captured_at, capture_status, source_kind) VALUES ($1, $2, 'success', 'survey') RETURNING id`, s1, t1).Scan(&f1); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO frames(stream_id, captured_at, capture_status, source_kind) VALUES ($1, $2, 'success', 'survey') RETURNING id`, s2, t1).Scan(&f2); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO survey_detections(frame_id, stream_id, captured_at, pipeline_version, conf_threshold, imgsz, person_count, car_count)
		VALUES ($1, $2, $3, 'v1', 0.1, 1600, 12, 0),
		       ($4, $5, $3, 'v1', 0.1, 1600, 0, 5)
	`, f1, s1, t1, f2, s2); err != nil {
		t.Fatal(err)
	}

	// Overview includes segment_counts excluding deleted streams.
	recOv := httptest.NewRecorder()
	s.handleDashboardOverview(recOv, httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/overview", nil))
	if recOv.Code != http.StatusOK {
		t.Fatalf("overview status=%d body=%s", recOv.Code, recOv.Body.String())
	}
	var ov struct {
		SegmentCounts map[string]int64 `json:"segment_counts"`
	}
	if err := json.Unmarshal(recOv.Body.Bytes(), &ov); err != nil {
		t.Fatal(err)
	}
	if ov.SegmentCounts["all"] != 2 || ov.SegmentCounts["video"] != 1 || ov.SegmentCounts["youtube"] != 1 || ov.SegmentCounts["still_image"] != 1 {
		t.Fatalf("unexpected segment_counts: %+v", ov.SegmentCounts)
	}

	// Dashboard streams filters by tags (using GIN index) and seen_people (using stream_survey_latest).
	recStr := httptest.NewRecorder()
	s.handleDashboardStreams(recStr, httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/streams?tags=FD&seen_people=1&include_image_urls=false", nil))
	if recStr.Code != http.StatusOK {
		t.Fatalf("streams status=%d body=%s", recStr.Code, recStr.Body.String())
	}
	var list struct {
		Total int64 `json:"total"`
		Items []struct {
			Stream struct {
				ID int64 `json:"id"`
			} `json:"stream"`
			SurveyLastPersonCount *int64 `json:"survey_last_person_count"`
		} `json:"items"`
	}
	if err := json.Unmarshal(recStr.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	if list.Total != 1 || len(list.Items) != 1 || list.Items[0].Stream.ID != s1 || list.Items[0].SurveyLastPersonCount == nil || *list.Items[0].SurveyLastPersonCount != 12 {
		t.Fatalf("unexpected streams result: %+v", list)
	}
}
