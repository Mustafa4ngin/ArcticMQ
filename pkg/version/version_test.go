package version

import (
	"runtime"
	"strings"
	"testing"
)

func TestGet(t *testing.T) {
	info := Get()
	if info.Version == "" {
		t.Error("Version should not be empty")
	}
	if info.GoVersion != runtime.Version() {
		t.Errorf("GoVersion mismatch: %s vs %s", info.GoVersion, runtime.Version())
	}
	if info.OS != runtime.GOOS {
		t.Errorf("OS mismatch: %s vs %s", info.OS, runtime.GOOS)
	}
	if info.Arch != runtime.GOARCH {
		t.Errorf("Arch mismatch: %s vs %s", info.Arch, runtime.GOARCH)
	}
	if info.Compiler != runtime.Compiler {
		t.Errorf("Compiler mismatch: %s vs %s", info.Compiler, runtime.Compiler)
	}
}

func TestString(t *testing.T) {
	info := Get()
	s := info.String()
	if !strings.Contains(s, "ArcticMQ") {
		t.Errorf("String() should contain 'ArcticMQ': %s", s)
	}
	if !strings.Contains(s, info.Version) {
		t.Errorf("String() should contain version: %s", s)
	}
	if !strings.Contains(s, runtime.GOOS) {
		t.Errorf("String() should contain OS: %s", s)
	}
}

func TestShort(t *testing.T) {
	if Short() != Version {
		t.Errorf("Short() should equal Version: %s vs %s", Short(), Version)
	}
}

func TestFull(t *testing.T) {
	full := Full()
	if !strings.HasPrefix(full, "ArcticMQ") {
		t.Errorf("Full() should start with ArcticMQ: %s", full)
	}
	if !strings.Contains(full, Version) {
		t.Errorf("Full() should contain version: %s", full)
	}
}

func TestVersionNotEmpty(t *testing.T) {
	if Version == "" {
		t.Error("Version should have a default value")
	}
	if Short() == "" {
		t.Error("Short() should not return empty")
	}
}