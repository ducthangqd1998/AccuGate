// Package version reports the build identity, set at link time with
//
//	-ldflags "-X github.com/ducthangqd1998/AccuGate/internal/version.Version=v1.2.3
//	          -X github.com/ducthangqd1998/AccuGate/internal/version.Revision=<commit>"
package version

import (
	"fmt"
	"runtime"
	"runtime/debug"
)

var (
	// Version is the release version, or "dev" for local builds.
	Version = "dev"
	// Revision is the source commit. When unset, it falls back to the VCS
	// stamp that go build records.
	Revision = ""
)

// Commit returns the source revision, or "unknown".
func Commit() string {
	if Revision != "" {
		return Revision
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				return setting.Value
			}
		}
	}
	return "unknown"
}

// String describes the build for --version output.
func String() string {
	return fmt.Sprintf("accugate %s (revision %s, %s %s/%s)", Version, Commit(), runtime.Version(), runtime.GOOS, runtime.GOARCH)
}
