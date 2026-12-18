// Package server exposes the Kafka operations as a local HTTP API and serves
// the embedded frontend.
package server

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/sternho/kafkaclient/internal/config"
	"github.com/sternho/kafkaclient/internal/kafka"
	"github.com/sternho/kafkaclient/internal/schemareg"
)

// Server is the HTTP API.
type Server struct {
	Store   *config.Store
	Manager *kafka.Manager
	Token   string
	Version string
	Static  fs.FS
	// Port is the listening port, used for Host header checks.
	Port string
}

// Handler returns the root handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	api := http.NewServeMux()

	api.HandleFunc("GET /api/info", s.info)

	api.HandleFunc("GET /api/clusters", s.listClusters)
	api.HandleFunc("POST /api/clusters", s.saveCluster)
	api.HandleFunc("POST /api/clusters/test", s.testCluster)
	api.HandleFunc("PUT /api/clusters/{id}", s.saveCluster)
	api.HandleFunc("DELETE /api/clusters/{id}", s.deleteCluster)

	api.HandleFunc("GET /api/clusters/{id}/overview", s.overview)
	api.HandleFunc("GET /api/clusters/{id}/topics", s.listTopics)
	api.HandleFunc("POST /api/clusters/{id}/topics", s.createTopic)
	api.HandleFunc("GET /api/clusters/{id}/topics/{topic}", s.getTopic)
	api.HandleFunc("DELETE /api/clusters/{id}/topics/{topic}", s.deleteTopic)
	api.HandleFunc("GET /api/clusters/{id}/topics/{topic}/configs", s.getTopicConfigs)
	api.HandleFunc("PATCH /api/clusters/{id}/topics/{topic}/configs", s.alterTopicConfigs)
	api.HandleFunc("POST /api/clusters/{id}/topics/{topic}/partitions", s.setPartitions)
	api.HandleFunc("POST /api/clusters/{id}/topics/{topic}/purge", s.purgeTopic)
	api.HandleFunc("POST /api/clusters/{id}/topics/{topic}/consume", s.consume)
	api.HandleFunc("POST /api/clusters/{id}/topics/{topic}/produce", s.produce)

	api.HandleFunc("GET /api/clusters/{id}/groups", s.listGroups)
	api.HandleFunc("GET /api/clusters/{id}/groups/{group}", s.getGroup)
	api.HandleFunc("POST /api/clusters/{id}/groups/{group}/reset", s.resetGroup)
	api.HandleFunc("DELETE /api/clusters/{id}/groups/{group}", s.deleteGroup)

	api.HandleFunc("GET /api/templates", s.listTemplates)
	api.HandleFunc("POST /api/templates", s.saveTemplate)
	api.HandleFunc("PUT /api/templates/{id}", s.saveTemplate)
	api.HandleFunc("DELETE /api/templates/{id}", s.deleteTemplate)

	s.registerPhase2(api)

	mux.Handle("/api/", s.auth(api))
	mux.Handle("/", s.static())
	return s.hostCheck(mux)
}

// hostCheck blocks DNS-rebinding attacks: only loopback Host headers pass.
func (s *Server) hostCheck(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil {
			host = r.Host
		}
		if host != "localhost" && host != "127.0.0.1" && host != "::1" && host != "[::1]" {
			http.Error(w, "forbidden host", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// auth requires the per-launch token, so other local web pages cannot call
// the API (a cross-origin page cannot set custom headers without CORS).
func (s *Server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get("X-Token")
		if subtle.ConstantTimeCompare([]byte(got), []byte(s.Token)) != 1 {
			writeErr(w, http.StatusUnauthorized, errors.New("session expired: open the link printed by kafkaclient.exe again"))
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) static() http.Handler {
	files := http.FileServerFS(s.Static)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if p == "" {
			p = "index.html"
		}
		if _, err := fs.Stat(s.Static, p); err != nil {
			// SPA fallback.
			if _, err := fs.Stat(s.Static, "index.html"); err != nil {
				http.Error(w, "frontend not built: run the build script (see README)", http.StatusNotFound)
				return
			}
			r.URL.Path = "/"
		}
		if strings.HasPrefix(p, "assets/") {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		} else {
			w.Header().Set("Cache-Control", "no-cache")
		}
		files.ServeHTTP(w, r)
	})
}

// ---------- helpers ----------

type apiError struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, apiError{Error: err.Error()})
}

func statusFor(err error) int {
	var ke *kerr.Error
	var re *schemareg.Error
	switch {
	case errors.As(err, &re):
		switch {
		case re.Status == http.StatusNotFound:
			return http.StatusNotFound
		case re.Status == http.StatusUnauthorized || re.Status == http.StatusForbidden || re.Status >= 500:
			return http.StatusBadGateway // not our own session token
		default:
			return http.StatusBadRequest
		}
	case errors.As(err, new(*kafka.InputError)), errors.Is(err, kafka.ErrNoRegistry), errors.Is(err, kafka.ErrNoAuthorizer):
		return http.StatusBadRequest
	case errors.Is(err, kafka.ErrReadOnly):
		return http.StatusForbidden
	case errors.Is(err, kafka.ErrTopicNotFound), errors.Is(err, kerr.UnknownTopicOrPartition), errors.Is(err, kerr.GroupIDNotFound):
		return http.StatusNotFound
	case errors.Is(err, kafka.ErrGroupActive):
		return http.StatusConflict
	case errors.As(err, &ke):
		return http.StatusBadRequest
	}
	return http.StatusBadGateway
}

func fail(w http.ResponseWriter, err error) {
	writeJSON(w, statusFor(err), apiError{Error: kafka.FriendlyError(err)})
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(io.LimitReader(r.Body, 32<<20))
	if err := dec.Decode(v); err != nil {
		writeErr(w, http.StatusBadRequest, errors.New("invalid JSON body: "+err.Error()))
		return false
	}
	return true
}

func (s *Server) conn(w http.ResponseWriter, r *http.Request) (*kafka.Conn, bool) {
	c, err := s.Manager.Get(r.PathValue("id"))
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return nil, false
	}
	return c, true
}

func (s *Server) info(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"version":    s.Version,
		"configPath": s.Store.Path(),
		"clientId":   s.Store.ClientID(),
		"warnings":   s.Store.Warnings,
		"time":       time.Now().UnixMilli(),
	})
}
