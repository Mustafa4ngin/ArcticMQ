package version

import (
	"fmt"
	"runtime"
)

// Build metadata — set via ldflags at build time:
//
//	go build -ldflags "-X github.com/Mustafa4ngin/ArcticMQ/pkg/version.Version=1.0.0
//	                    -X github.com/Mustafa4ngin/ArcticMQ/pkg/version.BuildTime=$(date -u +%Y-%m-%dT%H:%M:%SZ)
//	                    -X github.com/Mustafa4ngin/ArcticMQ/pkg/version.GitCommit=$(git rev-parse --short HEAD)"
var (
	Version   = "0.3.0"
	BuildTime = "unknown"
	GitCommit = "unknown"
)

// Info holds comprehensive version information.
type Info struct {
	Version   string
	BuildTime string
	GitCommit string
	GoVersion string
	OS        string
	Arch      string
	Compiler  string
}

// Get returns the current version info.
func Get() Info {
	return Info{
		Version:   Version,
		BuildTime: BuildTime,
		GitCommit: GitCommit,
		GoVersion: runtime.Version(),
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
		Compiler:  runtime.Compiler,
	}
}

// String returns a formatted version string.
func (i Info) String() string {
	return fmt.Sprintf("ArcticMQ %s (built %s, commit %s, %s %s/%s)",
		i.Version, i.BuildTime, i.GitCommit, i.GoVersion, i.OS, i.Arch)
}

// Short returns a short version string.
func Short() string {
	return Version
}

// Full returns the full version string.
func Full() string {
	return Get().String()
}