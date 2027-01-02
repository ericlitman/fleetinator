package telemetry

import (
	"reflect"
	"testing"
)

func TestParseDarwinIostatCPU(t *testing.T) {
	cases := []struct {
		name   string
		out    string
		want   float64
		wantOK bool
	}{
		{
			name: "loaded host second interval",
			out: "      cpu    load average\n" +
				" us sy id   1m   5m   15m\n" +
				" 47 16 37  103.01 55.57 45.61\n" +
				" 82 18  0  103.01 55.57 45.61\n",
			want:   100,
			wantOK: true,
		},
		{
			name: "moderate load",
			out: "      cpu    load average\n" +
				" us sy id   1m   5m   15m\n" +
				" 33 11 56  10.77 34.49 74.91\n" +
				" 34 13 53  10.77 34.49 74.91\n",
			want:   47,
			wantOK: true,
		},
		{
			name: "single boot-average sample rejected",
			out: "      cpu    load average\n" +
				" us sy id   1m   5m   15m\n" +
				" 33 11 56  10.77 34.49 74.91\n",
			wantOK: false,
		},
		{
			name:   "missing header rejected",
			out:    "47 16 37\n82 18 0\n",
			wantOK: false,
		},
		{
			name: "out of range idle rejected",
			out: " us sy id\n" +
				" 33 11 56\n" +
				" 0 0 105\n",
			wantOK: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := parseDarwinIostatCPU(tc.out)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v (got=%v)", ok, tc.wantOK, got)
			}
			if ok && got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestParseDarwinPressure(t *testing.T) {
	for out, want := range map[string]PressureLevel{"1": PressureNormal, "2": PressureElevated, "4": PressureSevere, "3": "", "": ""} {
		snap := parseDarwinPressure(out)
		if snap.Level != want || (snap.Error == "") != (want != "") {
			t.Errorf("level %q: got %+v, want %q", out, snap, want)
		}
	}
}

func TestParseSimlockStatus(t *testing.T) {
	const capacity = `"capacity":{"ios":{"running":2,"maxRunning":12,"reserved":1,"overLimit":false,"limit":16,"warm":1,"used":2},"global":{"running":3}}`
	for _, tc := range []struct {
		raw        string
		requesters []string
	}{
		{`{"devices":[],` + capacity + `}`, nil},
		{`{"leases":[{"requesterId":"ci-mini-slot-1"},{},{"requesterId":""},{"requesterId":"external"},{"requesterId":"ci-mini-slot-1"}],` + capacity + `}`, []string{"ci-mini-slot-1", "external"}},
	} {
		want := &SimlockStatus{Running: 2, Reserved: 1, MaxRunning: 12, MaxDevices: 16, Requesters: tc.requesters}
		if got, err := parseSimlockStatus([]byte(tc.raw)); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("got %+v err=%v, want %+v", got, err, want)
		}
	}
	for _, bad := range []string{``, `{}`, `{"capacity":{"ios":{"running":2,"maxRunning":12,"limit":16}}}`} {
		if got, err := parseSimlockStatus([]byte(bad)); err == nil {
			t.Errorf("expected %q to be rejected, got %+v", bad, got)
		}
	}
}
