package alerts

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/ericlitman/fleetinator/internal/auth"
)

func post(ctx context.Context, service, endpoint string, payload any, result any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil || (req.URL.Scheme != "https" && (req.URL.Scheme != "http" || !auth.IsLoopbackHost(req.URL.Hostname()))) {
		return fmt.Errorf("%s: invalid endpoint", service)
	}
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 15 * time.Second, CheckRedirect: auth.DisallowRedirects}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("%s: request failed", service)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s: HTTP %d", service, resp.StatusCode)
	}
	if result != nil {
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(result); err != nil {
			return fmt.Errorf("%s: invalid response", service)
		}
	}
	return nil
}

var undelivered sync.Map

func Page(ctx context.Context, key, urgency, title, body string) error {
	if _, ok := undelivered.Load(key); ok {
		if err := resolveUndelivered(ctx, key, title); err != nil {
			return err
		}
	}
	return hark(ctx, key, urgency, title, body)
}

func Resolve(ctx context.Context, key, title, body string) error {
	if err := hark(ctx, key, "", title, body); err != nil {
		return err
	}
	undelivered.Delete(key)
	return nil
}

func resolveUndelivered(ctx context.Context, key, title string) error {
	return Resolve(ctx, key, title, "No device received this page.")
}

func truncate(s string, limit int) string {
	for i := range s {
		if limit == 0 {
			return s[:i]
		}
		limit--
	}
	return s
}

type harkReply struct {
	OK           bool
	PageID       string
	Delivered    int
	Deduplicated bool
}

func (r harkReply) delivery(page bool) (accepted, resolve bool) {
	if !r.OK || !page {
		return r.OK, false
	}
	if r.Delivered == 0 && !r.Deduplicated {
		return false, true
	}
	return r.PageID != "" && (r.Delivered > 0 || r.Deduplicated), false
}

func hark(ctx context.Context, key, urgency, title, body string) error {
	webhook, group := os.Getenv("HARK_INFRA_WEBHOOK_URL"), os.Getenv("HARK_INFRA_ONCALL_GROUP_ID")
	if webhook == "" || group == "" {
		return errors.New("hark: missing infrastructure webhook or on-call group")
	}
	if token := os.Getenv("HARK_AGENT_TOKEN"); token != "" {
		body = strings.ReplaceAll(body, token, "[redacted]")
	}
	payload := map[string]string{"oncall": group, "dedupKey": key, "title": truncate(title, 80), "body": truncate(body, 2000)}
	if urgency == "" {
		payload["action"] = "resolve"
	} else {
		payload["urgency"] = urgency
	}
	var reply harkReply
	if err := post(ctx, "Hark", webhook, payload, &reply); err != nil {
		return err
	}
	if accepted, resolve := reply.delivery(urgency != ""); !accepted {
		err := fmt.Errorf("hark: %s was not delivered", key)
		if resolve {
			undelivered.Store(key, nil)
			return errors.Join(err, resolveUndelivered(ctx, key, title))
		}
		return err
	}
	return nil
}

func Capture(ctx context.Context, event string, properties map[string]any) error {
	token := os.Getenv("POSTHOG_PROJECT_TOKEN")
	if token == "" {
		return errors.New("PostHog: missing project token")
	}
	properties["$process_person_profile"] = false
	return post(ctx, "PostHog", "https://us.i.posthog.com/i/v0/e/", map[string]any{
		"api_key": token, "event": event, "distinct_id": "fleetinator", "properties": properties,
	}, nil)
}
