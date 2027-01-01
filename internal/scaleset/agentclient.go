package scaleset

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/ericlitman/fleetinator/internal/agent"
	"github.com/ericlitman/fleetinator/internal/auth"
	"github.com/ericlitman/fleetinator/internal/telemetry"
)

type agentClient struct {
	base, token string
}

func (c agentClient) call(ctx context.Context, op string, w telemetry.WorkerReport, jit string) (telemetry.WorkerReport, error) {
	var result telemetry.WorkerReport
	endpoint := c.base + "/" + w.WorkerID
	method := http.MethodPost
	var body io.Reader
	if op == "inspect" {
		method = http.MethodGet
		q := url.Values{"leaseId": {w.LeaseID}, "invocationId": {w.InvocationID}, "host": {w.Host}, "bootId": {w.BootID}, "slotIndex": {strconv.Itoa(w.SlotIndex)}}
		endpoint += "?" + q.Encode()
	} else {
		var payload any = w
		if op == "spawn" {
			endpoint = c.base + "/spawn"
			payload = agent.SpawnRequest{WorkerIdentity: w.WorkerIdentity, JITConfig: jit}
		} else {
			endpoint += "/" + op
		}
		data, err := json.Marshal(payload)
		if err != nil {
			return result, err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return result, fmt.Errorf("invalid agent endpoint: %s", auth.SanitizeError(err))
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 15 * time.Second, CheckRedirect: auth.DisallowRedirects}
	resp, err := client.Do(req)
	if err != nil {
		return result, fmt.Errorf("agent %s request failed: %s", op, auth.SanitizeError(err))
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return result, fmt.Errorf("agent %s returned %d", op, resp.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&result); err != nil {
		return result, fmt.Errorf("decode agent %s response: %s", op, auth.SanitizeError(err))
	}
	if result.WorkerIdentity != w.WorkerIdentity || (w.InvocationID != "" && w.InvocationID != result.InvocationID) {
		return result, errors.New("invalid agent worker identity")
	}
	return result, nil
}
