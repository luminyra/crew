package crew

import (
	"cmp"
	"strconv"
	"strings"
)

// Capability is something an executor can do, announced when it opens a
// session: an opaque name, such as "shell" or "browser", and an optional
// version, such as "1.4.2".
type Capability struct {
	Name    string `json:"name"`
	Version string `json:"version,omitempty"`
}

// Requirement is a capability a command needs. An executor meets it when
// it announced a capability of that name whose version is at least
// MinVersion; an empty MinVersion accepts any version.
type Requirement struct {
	Name       string `json:"name"`
	MinVersion string `json:"min_version,omitempty"`
}

// MetBy reports whether one of caps satisfies r.
func (r Requirement) MetBy(caps []Capability) bool {
	for _, c := range caps {
		if c.Name == r.Name && (r.MinVersion == "" || CompareVersions(c.Version, r.MinVersion) >= 0) {
			return true
		}
	}
	return false
}

func meets(caps []Capability, reqs []Requirement) bool {
	for _, r := range reqs {
		if !r.MetBy(caps) {
			return false
		}
	}
	return true
}

// CompareVersions compares two dotted versions, such as "1.10.0" and
// "1.9", and returns -1, 0 or +1. A leading "v" is ignored, and anything
// from the first "-" or "+" on is ignored too. Parts are compared as
// numbers when both are numeric and as text otherwise; missing parts count
// as zero, so "1.2" equals "1.2.0".
func CompareVersions(a, b string) int {
	pa, pb := versionParts(a), versionParts(b)
	for i := range max(len(pa), len(pb)) {
		x, y := part(pa, i), part(pb, i)
		nx, ex := strconv.ParseUint(x, 10, 64)
		ny, ey := strconv.ParseUint(y, 10, 64)
		var c int
		if ex == nil && ey == nil {
			c = cmp.Compare(nx, ny)
		} else {
			c = cmp.Compare(x, y)
		}
		if c != 0 {
			return c
		}
	}
	return 0
}

func versionParts(v string) []string {
	v = strings.TrimPrefix(v, "v")
	if i := strings.IndexAny(v, "-+"); i >= 0 {
		v = v[:i]
	}
	if v == "" {
		return nil
	}
	return strings.Split(v, ".")
}

func part(parts []string, i int) string {
	if i < len(parts) && parts[i] != "" {
		return parts[i]
	}
	return "0"
}
