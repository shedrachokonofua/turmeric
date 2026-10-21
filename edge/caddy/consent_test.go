package turmeric

import "testing"

func TestConsentEvaluate(t *testing.T) {
	tests := []struct {
		name    string
		cookie  string
		present bool
		mode    string
		want    ConsentState
	}{
		{name: "absent", mode: "opt_in", want: ConsentState{Mode: Cookieless}},
		{name: "absent ignores value", cookie: "analytics,replay,network", mode: "opt_in", want: ConsentState{Mode: Cookieless}},
		{name: "empty", present: true, mode: "opt_in", want: ConsentState{Mode: Declined}},
		{name: "none", cookie: "none", present: true, mode: "opt_in", want: ConsentState{Mode: Declined}},
		{name: "analytics", cookie: "analytics", present: true, mode: "opt_in", want: ConsentState{Mode: Full, Categories: ConsentCategories{Analytics: true}}},
		{name: "all categories", cookie: "analytics,replay,network", present: true, mode: "opt_in", want: ConsentState{Mode: Full, Categories: ConsentCategories{Analytics: true, Replay: true, Network: true}}},
		{name: "whitespace and duplicates", cookie: " network, analytics ,replay,analytics,", present: true, mode: "opt_in", want: ConsentState{Mode: Full, Categories: ConsentCategories{Analytics: true, Replay: true, Network: true}}},
		{name: "replay only", cookie: "replay", present: true, mode: "opt_in", want: ConsentState{Mode: Declined}},
		{name: "without analytics", cookie: "replay,network", present: true, mode: "opt_in", want: ConsentState{Mode: Declined}},
		{name: "unknown only", cookie: "all", present: true, mode: "opt_in", want: ConsentState{Mode: Declined}},
		{name: "unknown ignored", cookie: "analytics,unknown", present: true, mode: "opt_in", want: ConsentState{Mode: Full, Categories: ConsentCategories{Analytics: true}}},
		{name: "case sensitive", cookie: "Analytics,REPLAY,NETWORK", present: true, mode: "opt_in", want: ConsentState{Mode: Declined}},
		{name: "no substring grants", cookie: "notanalytics,replay", present: true, mode: "opt_in", want: ConsentState{Mode: Declined}},
		{name: "no decoding", cookie: "analytics%2Creplay", present: true, mode: "opt_in", want: ConsentState{Mode: Declined}},
		{name: "none overrides grants", cookie: "analytics,none,replay", present: true, mode: "opt_in", want: ConsentState{Mode: Declined}},
		{name: "unsupported mode", cookie: "analytics,replay,network", present: true, mode: "opt_out", want: ConsentState{Mode: Declined}},
		{name: "missing mode", want: ConsentState{Mode: Declined}},
		{name: "unsupported mode absent", mode: "opt_out", want: ConsentState{Mode: Declined}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Evaluate(tt.cookie, tt.present, tt.mode); got != tt.want {
				t.Errorf("Evaluate(%q, %t, %q) = %+v, want %+v", tt.cookie, tt.present, tt.mode, got, tt.want)
			}
		})
	}
}
