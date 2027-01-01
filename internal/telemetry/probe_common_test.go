//go:build unix

package telemetry

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestOnlyMountpointsCountAsVolumes(t *testing.T) {
	home := t.TempDir()
	plain := filepath.Join(home, "CI")
	if err := os.Mkdir(plain, 0700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	for path, want := range map[string]bool{plain: false, filepath.Join(home, "absent"): false, "/dev": true} {
		if got := isMountpoint(path); got != want {
			t.Errorf("isMountpoint(%s) = %v, want %v", path, got, want)
		}
	}
	t.Setenv("HOME", home)
	disks := (&Collector{Host: "h"}).Collect(context.Background()).Disks
	if len(disks) == 0 || disks[0].Path != home {
		t.Errorf("expected the home volume to be reported, got %+v", disks)
	}
}
