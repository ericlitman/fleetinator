package scaleset

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
)

func (m *Manager) Webhook() (http.Handler, error) {
	secret := []byte(os.Getenv("FLEETINATOR_GH_WEBHOOK_SECRET"))
	if len(secret) == 0 {
		return nil, errors.New("webhook listener requires FLEETINATOR_GH_WEBHOOK_SECRET")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /fleetinator/github/webhook", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
		if err != nil {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		digest, ok := strings.CutPrefix(r.Header.Get("X-Hub-Signature-256"), "sha256=")
		sig, err := hex.DecodeString(digest)
		mac := hmac.New(sha256.New, secret)
		_, _ = mac.Write(body)
		if !ok || err != nil || !hmac.Equal(sig, mac.Sum(nil)) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var event struct {
			Action     string
			Repository struct {
				FullName string `json:"full_name"`
			}
			Job struct{ Labels []string } `json:"workflow_job"`
		}
		if err := json.Unmarshal(body, &event); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		org, repo, _ := strings.Cut(event.Repository.FullName, "/")
		if r.Header.Get("X-GitHub-Event") == "workflow_job" && event.Action == "queued" && strings.EqualFold(org, m.config.Organization) && repo != "" && !strings.Contains(repo, "/") {
			for _, s := range m.sets {
				if matchesJob(s.cfg.Labels, event.Job.Labels) {
					select {
					case s.hints <- struct{}{}:
					default:
					}
					m.Wake()
				}
			}
		}
		w.WriteHeader(http.StatusAccepted)
	})
	return mux, nil
}
