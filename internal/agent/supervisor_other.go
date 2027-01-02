//go:build !linux && !darwin

package agent

import (
	"context"
	"errors"
	"net/http"
)

func (a *Agent) supervise(context.Context) (http.Handler, error) {
	return nil, errors.New("CI supervision requires Linux or macOS")
}
