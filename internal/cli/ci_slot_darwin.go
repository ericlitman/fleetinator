//go:build darwin

package cli

import (
	"errors"
	"strconv"

	"github.com/ericlitman/fleetinator/internal/agent"
)

func init() {
	runCISlot = func(args []string) error {
		if len(args) == 1 {
			if index, err := strconv.Atoi(args[0]); err == nil && index > 0 {
				return agent.RunCISlot(index)
			}
		}
		return errors.New("usage: fleetinator ci-slot <slot-index>")
	}
}
