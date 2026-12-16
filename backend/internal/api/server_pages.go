package api

import (
	"fmt"
	"net/http"
	"path"
	"strings"

	webassets "github.com/daydemir/stoarama/backend/web"
)

func loadHTMLPage(name string) ([]byte, error) {
	data, err := webassets.ReadHTML(name)
	if err != nil {
		return nil, fmt.Errorf("%s html not found: %w", name, err)
	}
	return data, nil
}

func loadStreamsHTML() ([]byte, error) {
	return loadHTMLPage("streams.html")
}

func loadDocsHTML() ([]byte, error) {
	return loadHTMLPage("docs.html")
}

func loadPricingHTML() ([]byte, error) {
	return loadHTMLPage("pricing.html")
}

func loadAdminHTML() ([]byte, error) {
	return loadHTMLPage("admin.html")
}

func loadRecordingsHTML() ([]byte, error) {
	return loadHTMLPage("recordings.html")
}

func loadOrgSettingsHTML() ([]byte, error) {
	return loadHTMLPage("org-settings.html")
}

func loadNASFilesHTML() ([]byte, error) {
	return loadHTMLPage("nas-files.html")
}

func writeHTML(w http.ResponseWriter, body []byte) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

func (s *Server) serveHTML(w http.ResponseWriter, r *http.Request, page staticPayload, fallback []byte) {
	if len(page.raw) > 0 {
		page.serve(w, r)
		return
	}
	writeHTML(w, fallback)
}

func (s *Server) handleStreamsApp(w http.ResponseWriter, r *http.Request) {
	s.serveHTML(w, r, s.streamsPage, s.streamsHTML)
}

func (s *Server) handleDocsApp(w http.ResponseWriter, r *http.Request) {
	s.serveHTML(w, r, s.docsPage, s.docsHTML)
}

func (s *Server) handlePricingApp(w http.ResponseWriter, r *http.Request) {
	s.serveHTML(w, r, s.pricingPage, s.pricingHTML)
}

func (s *Server) handleAdminApp(w http.ResponseWriter, r *http.Request) {
	s.serveHTML(w, r, s.adminPage, s.adminHTML)
}

func (s *Server) handleRecordingsApp(w http.ResponseWriter, r *http.Request) {
	s.serveHTML(w, r, s.recordingsPage, s.recordingsHTML)
}

func (s *Server) handleSharedRecordingsApp(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.sharedRecordingsEnabled() {
		http.NotFound(w, r)
		return
	}
	if len(s.sharedRecsPage.raw) > 0 {
		s.sharedRecsPage.serve(w, r)
		return
	}
	writeHTML(w, s.recordingsHTML)
}

func (s *Server) handleOrgSettingsApp(w http.ResponseWriter, r *http.Request) {
	s.serveHTML(w, r, s.orgSettingsPage, s.orgSettingsHTML)
}

func (s *Server) handleNASFilesApp(w http.ResponseWriter, r *http.Request) {
	s.serveHTML(w, r, s.nasFilesPage, s.nasFilesHTML)
}

func (s *Server) handleKoreaApp(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if strings.TrimSpace(q.Get("korea_family")) == "" {
		q.Set("korea_family", "all")
	}
	if strings.TrimSpace(q.Get("capture_types")) == "" && strings.TrimSpace(q.Get("capture_type")) == "" {
		q.Set("capture_types", "hls,http_video")
	}
	target := "/streams"
	if encoded := q.Encode(); encoded != "" {
		target += "?" + encoded
	}
	http.Redirect(w, r, target, http.StatusFound)
}

func (s *Server) handleDashboardStatic(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(strings.TrimSpace(r.URL.Path), "/static/")
	switch name {
	case "dashboard.js":
		if len(s.dashboardJS.raw) > 0 {
			s.dashboardJS.serve(w, r)
			return
		}
		body, err := webassets.ReadStatic(name)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		newStaticPayload(body, "text/javascript; charset=utf-8", "public, max-age=300", true).serve(w, r)
	case "fonts.css":
		if len(s.fontsCSS.raw) > 0 {
			s.fontsCSS.serve(w, r)
			return
		}
		body, err := loadStaticFontsCSS()
		if err != nil {
			http.NotFound(w, r)
			return
		}
		newStaticPayload(body, "text/css; charset=utf-8", "public, max-age=300", true).serve(w, r)
	default:
		http.NotFound(w, r)
	}
}

func loadStaticFontsCSS() ([]byte, error) {
	raw, err := webassets.ReadStatic("global-delivery/fonts.css")
	if err != nil {
		return nil, err
	}
	rewritten := strings.ReplaceAll(string(raw), "url(fonts/", "url(/static/fonts/")
	return []byte(rewritten), nil
}

func (s *Server) initStaticPayloads() {
	s.streamsPage = newStaticPayload(s.streamsHTML, "text/html; charset=utf-8", "no-cache", true)
	s.recordingsPage = newStaticPayload(s.recordingsHTML, "text/html; charset=utf-8", "no-cache", true)
	s.sharedRecsPage = newStaticPayload(s.recordingsHTML, "text/html; charset=utf-8", "no-store", true)
	s.accountPage = newStaticPayload(s.accountHTML, "text/html; charset=utf-8", "no-cache", true)
	s.orgSettingsPage = newStaticPayload(s.orgSettingsHTML, "text/html; charset=utf-8", "no-cache", true)
	s.nasFilesPage = newStaticPayload(s.nasFilesHTML, "text/html; charset=utf-8", "no-cache", true)
	s.docsPage = newStaticPayload(s.docsHTML, "text/html; charset=utf-8", "no-cache", true)
	s.pricingPage = newStaticPayload(s.pricingHTML, "text/html; charset=utf-8", "no-cache", true)
	s.adminPage = newStaticPayload(s.adminHTML, "text/html; charset=utf-8", "no-cache", true)
	if body, err := webassets.ReadStatic("dashboard.js"); err == nil {
		s.dashboardJS = newStaticPayload(body, "text/javascript; charset=utf-8", "public, max-age=300", true)
	}
	if body, err := loadStaticFontsCSS(); err == nil {
		s.fontsCSS = newStaticPayload(body, "text/css; charset=utf-8", "public, max-age=300", true)
	}
}

func (s *Server) handleStaticFont(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(strings.TrimSpace(r.URL.Path), "/static/fonts/")
	if name == "" || strings.Contains(name, "/") || strings.Contains(name, "..") || path.Ext(name) != ".woff2" {
		http.NotFound(w, r)
		return
	}
	data, err := webassets.ReadStatic("global-delivery/fonts/" + name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "font/woff2")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handleDocsRoot(w http.ResponseWriter, r *http.Request) {
	http.Redirect(w, r, "/docs/getting-started", http.StatusFound)
}

func (s *Server) redirectLegacyRelayGuide(w http.ResponseWriter, r *http.Request) {
	http.Redirect(w, r, "/docs/self-serve", http.StatusMovedPermanently)
}

func (s *Server) redirectDashboard(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimSpace(r.URL.Path)
	target := "/streams"
	switch {
	case path == "/dashboard", path == "/dashboard/overview", path == "/dashboard/streams":
		target = "/streams"
	case strings.HasPrefix(path, "/dashboard/stream/"):
		id := strings.TrimPrefix(path, "/dashboard/stream/")
		id = strings.TrimSpace(id)
		if id != "" {
			target = "/streams/" + id
		}
	case path == "/dashboard/discovery", path == "/dashboard/pipelines", path == "/dashboard/servers":
		target = "/admin"
	}
	if raw := strings.TrimSpace(r.URL.RawQuery); raw != "" {
		target += "?" + raw
	}
	http.Redirect(w, r, target, http.StatusMovedPermanently)
}
