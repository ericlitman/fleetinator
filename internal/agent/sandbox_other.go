//go:build unix && !linux

package agent

import (
	"context"
	"net/http"
)

func (a *Agent) sandboxRoutes(context.Context, *http.ServeMux) {}
