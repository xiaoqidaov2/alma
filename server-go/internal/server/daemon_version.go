package server

import (
	"os"
	"path/filepath"
	"strings"
)

// serverVersion resolves the Alma server version for /api/health. The
// bundle's own stamps win over the inherited ALMA_VERSION env: after an
// in-place update replaced the binaries, a launcher (daemon definition,
// desktop app inheriting a stale user environment) can still pass the
// previous version, and health must report the code actually running,
// not the caller's memory of it. Order: server.mjs's
// "// alma-version: X" header, the binary's stamped BuildVersion,
// almapack's VERSION file ("alma-server X") beside the bundle, and only
// then ALMA_VERSION as a fallback for unstamped dev builds.
func (s *Server) serverVersion() string {
	if v := bundleVersion(s.nodeScript); v != "" {
		return v
	}
	if v := strings.TrimSpace(s.cfg.BuildVersion); v != "" {
		return v
	}
	if v := versionFileVersion(s.nodeGetenv("ALMA_APP_PATH"), s.nodeScript); v != "" {
		return v
	}
	if v := strings.TrimSpace(s.nodeGetenv("ALMA_VERSION")); v != "" {
		return v
	}
	return ""
}

func versionFileVersion(appPath, nodeScript string) string {
	var candidates []string
	if appPath != "" {
		candidates = append(candidates, filepath.Join(appPath, "VERSION"))
	}
	if nodeScript != "" {
		dir := filepath.Dir(nodeScript)
		candidates = append(candidates, filepath.Join(dir, "VERSION"), filepath.Join(filepath.Dir(dir), "VERSION"))
	}
	for _, p := range candidates {
		b, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		if v := parseVersionFile(string(b)); v != "" {
			return v
		}
	}
	return ""
}

func parseVersionFile(raw string) string {
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if v, ok := strings.CutPrefix(line, "alma-server "); ok {
			if v = strings.TrimSpace(v); v != "" {
				return v
			}
		}
	}
	// Bare single-line version file fallback.
	if first := strings.TrimSpace(strings.SplitN(raw, "\n", 2)[0]); first != "" && !strings.ContainsAny(first, " \t") {
		return first
	}
	return ""
}
