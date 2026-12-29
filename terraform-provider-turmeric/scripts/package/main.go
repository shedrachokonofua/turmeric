// Packs cross-compiled terraform-provider-turmeric binaries into OpenTofu
// filesystem_mirror archives and writes SHA256SUMS.
package main

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
)

type target struct {
	goos   string
	goarch string
}

var targets = []target{
	{goos: "linux", goarch: "amd64"},
	{goos: "linux", goarch: "arm64"},
	{goos: "darwin", goarch: "arm64"},
}

func main() {
	version := flag.String("version", "", "provider version without leading v (e.g. 0.1.0)")
	outDir := flag.String("out", "dist", "output directory for zip archives and SHA256SUMS")
	flag.Parse()

	ver := strings.TrimPrefix(strings.TrimSpace(*version), "v")
	if ver == "" {
		die("missing -version")
	}
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		die("mkdir %s: %v", *outDir, err)
	}

	tmpDir, err := os.MkdirTemp("", "tfp-build-*")
	if err != nil {
		die("mktemp: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	binaryName := fmt.Sprintf("terraform-provider-turmeric_v%s", ver)
	var sumLines []string
	for _, tgt := range targets {
		binPath := filepath.Join(tmpDir, fmt.Sprintf("%s_%s_%s", binaryName, tgt.goos, tgt.goarch))
		cmd := exec.Command(
			"go", "build",
			"-trimpath",
			"-ldflags", fmt.Sprintf("-s -w -X main.version=%s", ver),
			"-o", binPath,
			".",
		)
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS="+tgt.goos, "GOARCH="+tgt.goarch)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Run(); err != nil {
			die("build %s/%s: %v", tgt.goos, tgt.goarch, err)
		}

		zipName := fmt.Sprintf("terraform-provider-turmeric_%s_%s_%s.zip", ver, tgt.goos, tgt.goarch)
		zipPath := filepath.Join(*outDir, zipName)
		if err := writeZip(zipPath, binaryName, binPath); err != nil {
			die("zip %s: %v", zipName, err)
		}
		sum, err := fileSHA256(zipPath)
		if err != nil {
			die("sha256 %s: %v", zipName, err)
		}
		sumLines = append(sumLines, fmt.Sprintf("%s  %s", sum, zipName))
	}

	sort.Slice(sumLines, func(i, j int) bool {
		return strings.SplitN(sumLines[i], "  ", 2)[1] < strings.SplitN(sumLines[j], "  ", 2)[1]
	})
	sumsPath := filepath.Join(*outDir, "SHA256SUMS")
	if err := os.WriteFile(sumsPath, []byte(strings.Join(sumLines, "\n")+"\n"), 0o644); err != nil {
		die("write SHA256SUMS: %v", err)
	}
	fmt.Print(strings.Join(sumLines, "\n") + "\n")
}

func writeZip(zipPath, entryName, srcPath string) error {
	zf, err := os.Create(zipPath)
	if err != nil {
		return err
	}
	defer zf.Close()

	zw := zip.NewWriter(zf)
	hdr := &zip.FileHeader{
		Name:   entryName,
		Method: zip.Deflate,
	}
	hdr.SetMode(0o755)
	w, err := zw.CreateHeader(hdr)
	if err != nil {
		_ = zw.Close()
		return err
	}
	sf, err := os.Open(srcPath)
	if err != nil {
		_ = zw.Close()
		return err
	}
	defer sf.Close()
	if _, err := io.Copy(w, sf); err != nil {
		_ = zw.Close()
		return err
	}
	return zw.Close()
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func die(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
