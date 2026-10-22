package turmeric

import "strings"

// ConsentMode determines whether bootstrap injection uses persistent identity,
// uses an ephemeral identity, or is forbidden.
type ConsentMode string

const (
	// Full permits injection with identity and session cookies.
	Full ConsentMode = "full"
	// Cookieless permits injection without reading or writing identity cookies.
	Cookieless ConsentMode = "cookieless"
	// Declined forbids injection and requires renewal to reject consent.
	Declined ConsentMode = "declined"
)

// ConsentCategories contains explicit grants only. A capture feature is
// effective only when its remote-config switch is on and its category is
// granted; see spec/edge.md for the mapping.
type ConsentCategories struct {
	Analytics bool `json:"analytics"`
	Replay    bool `json:"replay"`
	Network   bool `json:"network"`
}

// ConsentState pairs an injection mode with its granted categories. Categories
// are all false unless Mode is Full.
type ConsentState struct {
	Mode       ConsentMode
	Categories ConsentCategories
}

// Evaluate interprets the turmeric_consent cookie in opt_in mode. An absent
// cookie is undecided (Cookieless); a present cookie requires analytics for Full.
// Categories are exact, case-sensitive comma-separated names with surrounding
// whitespace ignored. Unknown names grant nothing; none overrides all grants.
// Unsupported modes fail closed as Declined with no granted categories.
func Evaluate(cookieValue string, present bool, mode string) ConsentState {
	if mode != "opt_in" {
		return ConsentState{Mode: Declined}
	}
	if !present {
		return ConsentState{Mode: Cookieless}
	}

	var categories ConsentCategories
	for _, category := range strings.Split(cookieValue, ",") {
		switch strings.TrimSpace(category) {
		case "none":
			return ConsentState{Mode: Declined}
		case "analytics":
			categories.Analytics = true
		case "replay":
			categories.Replay = true
		case "network":
			categories.Network = true
		}
	}
	if !categories.Analytics {
		return ConsentState{Mode: Declined}
	}
	return ConsentState{Mode: Full, Categories: categories}
}
