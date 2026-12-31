package telemetry

import "testing"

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
