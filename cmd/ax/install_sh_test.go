// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

func buildTestTarGz(t *testing.T, name, content string) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	hdr := &tar.Header{
		Name: name,
		Mode: 0o755,
		Size: int64(len(content)),
	}
	if err := tw.WriteHeader(hdr); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:])
}

func TestInstallShAXVersion(t *testing.T) {
	for _, tool := range []string{"sh", "curl", "tar"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not available in PATH", tool)
		}
	}
	installScript, err := filepath.Abs(filepath.Join("..", "..", "install.sh"))
	if err != nil {
		t.Fatal(err)
	}
	archive, archiveSHA := buildTestTarGz(t, "ax", "#!/bin/sh\necho v0.4.0\n")
	machine, err := exec.Command("uname", "-m").Output()
	if err != nil {
		t.Fatal(err)
	}
	arch := runtime.GOARCH
	switch strings.TrimSpace(string(machine)) {
	case "x86_64", "amd64":
		arch = "amd64"
	case "arm64", "aarch64":
		arch = "arm64"
	}
	asset := fmt.Sprintf("ax_%s_%s.tar.gz", runtime.GOOS, arch)

	// Serve release assets locally so the installer test never depends on
	// GitHub's redirect behavior or network availability.
	var fetchedScript atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "ax_"):
			_, _ = w.Write(archive)
		case strings.Contains(r.URL.Path, "checksums.txt"):
			_, _ = fmt.Fprintf(w, "%s  %s\n", archiveSHA, asset)
		case strings.Contains(r.URL.Path, "images.env"):
			_, _ = fmt.Fprint(w, "AX_SERVER_IMAGE=ghcr.io/google/ax/ax-server@sha256:s\nAX_RUNNER_IMAGE=ghcr.io/google/ax/ax-runner@sha256:r\nAX_RUNNER_VOLUME_REF=ghcr.io/google/ax/ax-runner-volume@sha256:v\n")
		case strings.Contains(r.URL.Path, "install.sh"):
			fetchedScript.Store(true)
			http.NotFound(w, r)
		default:
			_, _ = fmt.Fprintf(w, "%s  %s\n", archiveSHA, asset)
		}
	}))
	defer srv.Close()

	tmp := t.TempDir()
	installDir := filepath.Join(tmp, "bin")
	cmd := exec.Command("sh", installScript)
	cmd.Env = append(os.Environ(),
		"AX_VERSION=v0.4.0",
		"AX_INSTALL_DIR="+installDir,
		"AX_GITHUB_REPO=",
		"AX_RELEASE_BASE_URL="+srv.URL+"/releases/download/v0.4.0",
		"AX_INSTALL_LOCAL_BIN=",
		"NO_PROXY=*",
		"no_proxy=*",
	)
	b, err := cmd.CombinedOutput()
	out := string(b)
	if err != nil {
		t.Fatalf("install.sh failed: %v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(installDir, "ax")); err != nil {
		t.Fatalf("expected ax installed: %v\n%s", err, out)
	}
	if fetchedScript.Load() {
		t.Error("expected install.sh to install AX_VERSION itself, not fetch that release's install.sh")
	}
	for _, want := range []string{
		"ax-server         ghcr.io/google/ax/ax-server@sha256:s",
		"ax-runner         ghcr.io/google/ax/ax-runner@sha256:r",
		"ax-runner-volume  ghcr.io/google/ax/ax-runner-volume@sha256:v",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("expected install.sh output to contain %q, got:\n%s", want, out)
		}
	}
}
