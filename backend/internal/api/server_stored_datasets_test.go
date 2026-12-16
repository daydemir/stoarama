package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/daydemir/stoarama/backend/internal/stored"
)

func TestStoredDatasetsSyncBillingAndOrgAccess(t *testing.T) {
	fx := dayKEReady(t)
	ctx := context.Background()

	var pin string
	if err := fx.pool.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&pin); err != nil {
		t.Fatalf("read pin: %v", err)
	}

	// Sync must reject a recording owned by another account (or missing).
	txBad, err := fx.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	err = stored.SyncTx(ctx, txBad, stored.SyncInput{
		Slug:                stored.SlugGlobalStreetScores,
		AccountID:           47,
		Title:               "Global Street Scores",
		Generation:          pin,
		Measurement:         stored.Measurement{StoredBytes: 7_920_000_000_000, FileCount: 60757, RecordingIDs: []int64{999999}},
		RateCentsPerTBMonth: 2000,
	})
	_ = txBad.Rollback(ctx)
	if err == nil {
		t.Fatalf("expected SyncTx to reject missing/foreign recording")
	}

	// Sync validly for account 47 with recording 31 and a future billing_starts_at.
	futureStart := time.Now().UTC().AddDate(1, 0, 0).Truncate(24 * time.Hour)
	tx, err := fx.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stored.SyncTx(ctx, tx, stored.SyncInput{
		Slug:                stored.SlugGlobalStreetScores,
		AccountID:           47,
		Title:               "Global Street Scores",
		Generation:          pin,
		Measurement:         stored.Measurement{StoredBytes: 7_920_000_000_000, FileCount: 60757, RecordingIDs: []int64{31}},
		RateCentsPerTBMonth: 2000,
		BillingStartsAt:     &futureStart,
		SetBillingStartsAt:  true,
	}); err != nil {
		t.Fatalf("SyncTx failed: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	srv := &Server{pool: fx.pool}

	// 1. GET /api/v1/account/stored as account 47 returns the dataset with pin_matches=true.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/account/stored", nil)
	req = req.WithContext(context.WithValue(req.Context(), accountPrincipalContextKey, accountPrincipal{AccountID: 47}))
	rec := httptest.NewRecorder()
	srv.handleAccountStoredList(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("handleAccountStoredList status = %d body=%s", rec.Code, rec.Body.String())
	}
	var listResp struct {
		Datasets []stored.View `json:"datasets"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode stored list: %v", err)
	}
	if len(listResp.Datasets) != 1 || !listResp.Datasets[0].PinMatches || listResp.Datasets[0].StoredTB != 7.92 || listResp.Datasets[0].MonthlyAmountCents != 15840 {
		t.Fatalf("unexpected datasets: %+v", listResp.Datasets)
	}

	// 2. authorizeStoredDataset allows account 47 and rejects other orgs (403) and pull-scoped principals (403).
	checkAuth := func(p accountPrincipal, slug string) int {
		r := httptest.NewRequest(http.MethodGet, "/api/v1/account/stored/"+slug+"/metadata", nil)
		rctx := chi.NewRouteContext()
		rctx.URLParams.Add("slug", slug)
		r = r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, rctx))
		r = r.WithContext(context.WithValue(r.Context(), accountPrincipalContextKey, p))
		w := httptest.NewRecorder()
		if srv.authorizeStoredDataset(w, r) {
			w.WriteHeader(http.StatusOK)
		}
		return w.Code
	}
	if got := checkAuth(accountPrincipal{AccountID: 47}, "global-street-scores"); got != http.StatusOK {
		t.Fatalf("org 47 auth = %d, want 200", got)
	}
	if got := checkAuth(accountPrincipal{AccountID: 99}, "global-street-scores"); got != http.StatusForbidden {
		t.Fatalf("org 99 auth = %d, want 403", got)
	}
	pullKeyID := int64(1)
	if got := checkAuth(accountPrincipal{AccountID: 47, APIKeyID: &pullKeyID, KeyScopes: []string{accountScopePull}}, "global-street-scores"); got != http.StatusForbidden {
		t.Fatalf("pull-scoped auth = %d, want 403", got)
	}

	// 3. GET /api/v1/account/billing includes stored_content (scheduled before Jan 1, 2027, not added to projected total).
	breq := httptest.NewRequest(http.MethodGet, "/api/v1/account/billing", nil)
	breq = breq.WithContext(context.WithValue(breq.Context(), accountPrincipalContextKey, accountPrincipal{AccountID: 47}))
	brec := httptest.NewRecorder()
	srv.handleAccountBillingMe(brec, breq)
	if brec.Code != http.StatusOK {
		t.Fatalf("handleAccountBillingMe status = %d body=%s", brec.Code, brec.Body.String())
	}
	var billResp struct {
		ProjectedTotalCents int64         `json:"projected_total_amount_cents"`
		StoredContent       []stored.View `json:"stored_content"`
	}
	if err := json.Unmarshal(brec.Body.Bytes(), &billResp); err != nil {
		t.Fatalf("decode billing: %v", err)
	}
	if len(billResp.StoredContent) != 1 || billResp.StoredContent[0].BillingState != stored.BillingScheduled {
		t.Fatalf("unexpected billing stored_content: %+v", billResp.StoredContent)
	}
	if billResp.ProjectedTotalCents != 0 {
		t.Fatalf("expected projected_total_amount_cents=0 while scheduled, got %d", billResp.ProjectedTotalCents)
	}

	// 3b. Active dataset with stale generation (pin_matches=false) must NOT be added to projected total.
	pastStart := time.Now().UTC().Add(-24 * time.Hour)
	fx.exec(`UPDATE stored_datasets SET billing_starts_at=$1, generation=repeat('0',32) WHERE slug='global-street-scores'`, pastStart)
	brecStale := httptest.NewRecorder()
	srv.handleAccountBillingMe(brecStale, breq)
	if brecStale.Code != http.StatusOK {
		t.Fatalf("handleAccountBillingMe(stale) status = %d", brecStale.Code)
	}
	var staleResp struct {
		ProjectedTotalCents int64         `json:"projected_total_amount_cents"`
		StoredContent       []stored.View `json:"stored_content"`
	}
	if err := json.Unmarshal(brecStale.Body.Bytes(), &staleResp); err != nil {
		t.Fatalf("decode stale billing: %v", err)
	}
	if len(staleResp.StoredContent) != 1 || staleResp.StoredContent[0].PinMatches || staleResp.ProjectedTotalCents != 0 {
		t.Fatalf("expected stale active dataset excluded from projected total, got pin_matches=%v total=%d", staleResp.StoredContent[0].PinMatches, staleResp.ProjectedTotalCents)
	}

	// 4. Signed-out GET /stored/global-street-scores redirects to /account?redirect_path=...
	preq := httptest.NewRequest(http.MethodGet, "/stored/global-street-scores", nil)
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("slug", "global-street-scores")
	preq = preq.WithContext(context.WithValue(preq.Context(), chi.RouteCtxKey, rctx))
	prec := httptest.NewRecorder()
	srv.handleStoredDatasetPage(prec, preq)
	if prec.Code != http.StatusFound || !strings.HasPrefix(prec.Header().Get("Location"), "/account?redirect_path=") {
		t.Fatalf("signed-out /stored/global-street-scores = %d loc=%q, want 302 to /account", prec.Code, prec.Header().Get("Location"))
	}
}
