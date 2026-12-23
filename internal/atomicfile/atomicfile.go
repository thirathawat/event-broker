// Package atomicfile replaces files so that a crash or a power loss leaves either the
// old or the new content.
package atomicfile

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

// temporarySuffix marks a file that isn't complete. The next Write replaces it.
const temporarySuffix = ".tmp"

// Write replaces the content of the file at path, or creates the file. When it
// returns, the content survives a power loss. Don't write the same path at the same
// time.
func Write(path string, content []byte) error {
	file, err := os.OpenFile(path+temporarySuffix, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = file.Write(content)
	if err == nil {
		err = file.Sync()
	}
	if err := errors.Join(err, file.Close()); err != nil {
		return err
	}
	if err := os.Rename(path+temporarySuffix, path); err != nil {
		return err
	}
	return SyncDir(filepath.Dir(path))
}

// CreateDir creates a directory if it doesn't exist. When it returns, the directory
// survives a power loss.
func CreateDir(dir string) error {
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	// A process that stopped before might have created the directory without this.
	return SyncDir(filepath.Dir(filepath.Clean(dir)))
}

// SyncDir makes created, renamed, and removed files in dir survive a power loss.
func SyncDir(dir string) error {
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}
