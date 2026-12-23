package atomicfile

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWriteReplacesTheContent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "file")
	for _, content := range []string{"long content", "short"} {
		if err := Write(path, []byte(content)); err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(path); err != nil || string(got) != content {
			t.Errorf("content = %q, %v, want %q", got, err, content)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Errorf("directory has %v, %v, want one file", entries, err)
	}
}

func TestFailedWriteKeepsTheContent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if err := Write(path, []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path+temporarySuffix, 0o700); err != nil { // Blocks the new file.
		t.Fatal(err)
	}
	if err := Write(path, []byte("new")); err == nil {
		t.Error("Write succeeded, want an error")
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "old" {
		t.Errorf("content = %q, %v, want %q", got, err, "old")
	}
}

func TestCreateDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	for range 2 {
		if err := CreateDir(dir); err != nil {
			t.Fatal(err)
		}
	}
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		t.Errorf("Stat = %v, %v, want a directory", info, err)
	}
	if err := CreateDir(filepath.Join(dir, "missing", "child")); err == nil {
		t.Error("CreateDir without a parent succeeded, want an error")
	}
}

func TestCreateDirSyncsTheParent(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can open the directory anyway")
	}
	for _, suffix := range []string{"", "/"} {
		parent := t.TempDir()
		if err := os.Chmod(parent, 0o300); err != nil {
			t.Fatal(err)
		}
		for _, attempt := range []string{"first", "second"} {
			if err := CreateDir(filepath.Join(parent, "data") + suffix); err == nil {
				t.Errorf("%s CreateDir with the suffix %q succeeded, want an error from the parent", attempt, suffix)
			}
		}
		if err := os.Chmod(parent, 0o700); err != nil {
			t.Fatal(err)
		}
	}
}
