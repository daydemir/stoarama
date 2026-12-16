package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"

	"github.com/daydemir/stoarama/backend/internal/stored"
	"github.com/daydemir/stoarama/backend/internal/util"
	webassets "github.com/daydemir/stoarama/backend/web"
)

type storedPageConfig struct {
	API            string  `json:"api"`
	PagePath       string  `json:"pagePath"`
	FilesPath      string  `json:"filesPath"`
	Slug           string  `json:"slug"`
	Title          string  `json:"title"`
	OrgName        string  `json:"orgName"`
	StoredTB       float64 `json:"storedTB"`
	FileCount      int     `json:"fileCount"`
	RecordingCount int     `json:"recordingCount"`
	PinMatches     bool    `json:"pinMatches"`
	BackHref       string  `json:"backHref"`
	SettingsHref   string  `json:"settingsHref"`
}

// handleAccountStoredList returns all hosted R2 datasets owned by the caller's org.
func (s *Server) handleAccountStoredList(w http.ResponseWriter, r *http.Request) {
	principal, ok := accountPrincipalFromContext(r.Context())
	if !ok {
		util.WriteError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if isPullScopedPrincipal(principal) {
		util.WriteError(w, http.StatusForbidden, "forbidden")
		return
	}
	datasets, err := stored.LoadForAccount(r.Context(), s.pool, principal.AccountID, time.Now().UTC())
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("load stored datasets: %v", err))
		return
	}
	util.WriteJSON(w, http.StatusOK, map[string]any{"datasets": datasets})
}

// authorizeStoredDataset verifies that the authenticated org owns the named
// stored dataset slug and is not pull-scoped.
func (s *Server) authorizeStoredDataset(w http.ResponseWriter, r *http.Request) bool {
	principal, ok := accountPrincipalFromContext(r.Context())
	if !ok {
		util.WriteError(w, http.StatusUnauthorized, "Sign in to your Stoarama organization to view this dataset.")
		return false
	}
	if isPullScopedPrincipal(principal) {
		util.WriteError(w, http.StatusForbidden, "This dataset is restricted to organization members.")
		return false
	}
	slug, valid := stored.ValidSlug(chi.URLParam(r, "slug"))
	if !valid {
		http.NotFound(w, r)
		return false
	}
	ds, err := stored.LoadBySlug(r.Context(), s.pool, slug, time.Now().UTC())
	if errors.Is(err, pgx.ErrNoRows) {
		http.NotFound(w, r)
		return false
	}
	if err != nil {
		util.WriteError(w, http.StatusServiceUnavailable, "Stored dataset metadata is temporarily unavailable.")
		return false
	}
	if ds.AccountID != principal.AccountID {
		util.WriteError(w, http.StatusForbidden, "This dataset belongs to another organization.")
		return false
	}
	return true
}

// handleStoredDatasetPage serves the org-scoped duplicate of the Global Street
// Scores delivery view (/stored/{slug} and /stored/{slug}/files). Signed-out
// browsers redirect to /account?redirect_path=...; other orgs receive 404.
func (s *Server) handleStoredDatasetPage(w http.ResponseWriter, r *http.Request) {
	slug, valid := stored.ValidSlug(chi.URLParam(r, "slug"))
	if !valid {
		http.NotFound(w, r)
		return
	}
	principal, err := s.authenticateAccountSessionRequest(r)
	if err != nil {
		target := "/account?redirect_path=" + url.QueryEscape(r.URL.RequestURI())
		http.Redirect(w, r, target, http.StatusFound)
		return
	}
	if isPullScopedPrincipal(principal) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	ds, err := stored.LoadBySlug(r.Context(), s.pool, slug, time.Now().UTC())
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && ds.AccountID != principal.AccountID) {
		http.NotFound(w, r)
		return
	}
	if err != nil {
		http.Error(w, "stored dataset unavailable", http.StatusServiceUnavailable)
		return
	}

	var orgName string
	_ = s.pool.QueryRow(r.Context(), `SELECT COALESCE(NULLIF(btrim(name),''), email) FROM accounts WHERE id=$1`, principal.AccountID).Scan(&orgName)
	if orgName == "" {
		orgName = "Organization"
	}

	pageName := "global-delivery/index.html"
	isFiles := strings.HasSuffix(r.URL.Path, "/files")
	if isFiles {
		pageName = "global-delivery/files.html"
	}
	body, err := webassets.ReadStatic(pageName)
	if err != nil {
		http.NotFound(w, r)
		return
	}

	cfg := storedPageConfig{
		API:            "/api/v1/account/stored/" + string(slug),
		PagePath:       ds.PagePath,
		FilesPath:      ds.FilesPath,
		Slug:           string(slug),
		Title:          ds.Title,
		OrgName:        orgName,
		StoredTB:       ds.StoredTB,
		FileCount:      ds.FileCount,
		RecordingCount: ds.RecordingCount,
		PinMatches:     ds.PinMatches,
		BackHref:       "/recordings",
		SettingsHref:   "/org-settings",
	}
	cfgJSON, _ := json.Marshal(cfg)
	headInject := []byte(`<style>.org-stored-bar{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:10px;padding:10px 14px;margin:0 0 16px;border:1px solid var(--line,#d8d4cb);background:var(--soft,#f5f2eb);font:12px/1.4 'IBM Plex Mono',monospace}.org-stored-bar a{text-decoration:none;font-weight:500}.org-stored-links{display:flex;gap:14px;flex-wrap:wrap}</style><script>window.GLOBAL_DELIVERY=` + string(cfgJSON) + `;</script></head>`)
	body = bytes.Replace(body, []byte("</head>"), headInject, 1)

	banner := fmt.Sprintf(
		`<div class="org-stored-bar" role="region" aria-label="Organization stored dataset"><span><strong>%s</strong> · %s · %.2f TB stored (%d recordings)</span><span class="org-stored-links"><a href="/recordings">← Recordings</a><a href="/org-settings">Org settings &amp; billing</a></span></div>`,
		html.EscapeString(orgName),
		html.EscapeString(ds.Title),
		ds.StoredTB,
		ds.RecordingCount,
	)
	body = bytes.Replace(body, []byte("<main>"), []byte("<main>"+banner), 1)
	if isFiles {
		body = bytes.Replace(body, []byte(`href="/global-street-scores-delivery"`), []byte(`href="`+html.EscapeString(ds.PagePath)+`"`), 1)
	} else {
		body = bytes.Replace(body, []byte(`href="/global-street-scores-delivery/files"`), []byte(`href="`+html.EscapeString(ds.FilesPath)+`"`), 1)
	}

	w.Header().Set("Cache-Control", "private, no-store")
	writeHTML(w, body)
}
