// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package artifacts

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/runatlantis/atlantis/server/logging"
)

// Store keeps plan archives outside the database. The database row names its
// archive by key, so an object without a row is garbage.
type Store interface {
	// Put writes the whole object or nothing.
	Put(key string, content []byte) error
	Get(key string) ([]byte, error)
	// Delete succeeds when the object is already gone.
	Delete(key string) error
	List() ([]Object, error)
}

// Object is one stored archive.
type Object struct {
	Key        string
	ModifiedAt time.Time
}

const planKeyDir = "plans"

var planKeyPattern = regexp.MustCompile(`^` + planKeyDir + `/[0-9A-Za-z-]+\.zip$`)

// planKey names the archive of one producing job. Job IDs are unique, so a
// replan never overwrites an object that an older row still names.
func planKey(jobID string) string {
	return planKeyDir + "/" + jobID + ".zip"
}

func checkKey(key string) error {
	if !planKeyPattern.MatchString(key) {
		return fmt.Errorf("invalid plan archive key %q", key)
	}
	return nil
}

// Directory stores each archive as one file. With several servers, every
// server must mount the same directory.
type Directory struct {
	root *os.Root
}

// NewDirectory creates dir when it is missing.
func NewDirectory(dir string) (*Directory, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("creating plan archive directory: %w", err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("opening plan archive directory: %w", err)
	}
	if err := root.Mkdir(planKeyDir, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
		_ = root.Close()
		return nil, fmt.Errorf("creating plan archive directory: %w", err)
	}
	return &Directory{root: root}, nil
}

func (d *Directory) Close() error { return d.root.Close() }

const tmpSuffix = ".tmp"

// Put writes a temporary file and renames it, so a reader never sees a
// partial archive.
func (d *Directory) Put(key string, content []byte) error {
	if err := checkKey(key); err != nil {
		return err
	}
	tmp := key + tmpSuffix
	if err := d.root.WriteFile(tmp, content, 0600); err != nil {
		_ = d.root.Remove(tmp)
		return fmt.Errorf("writing plan archive %q: %w", key, err)
	}
	if err := d.root.Rename(tmp, key); err != nil {
		_ = d.root.Remove(tmp)
		return fmt.Errorf("writing plan archive %q: %w", key, err)
	}
	return nil
}

func (d *Directory) Get(key string) ([]byte, error) {
	if err := checkKey(key); err != nil {
		return nil, err
	}
	content, err := d.root.ReadFile(key)
	if err != nil {
		return nil, fmt.Errorf("reading plan archive %q: %w", key, err)
	}
	return content, nil
}

// Delete also accepts the temporary files that List reports.
func (d *Directory) Delete(key string) error {
	if err := checkKey(strings.TrimSuffix(key, tmpSuffix)); err != nil {
		return err
	}
	if err := d.root.Remove(key); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("deleting plan archive %q: %w", key, err)
	}
	return nil
}

// List includes temporary files that a failed Put left behind, so the cleanup
// job removes them too.
func (d *Directory) List() ([]Object, error) {
	entries, err := fs.ReadDir(d.root.FS(), planKeyDir)
	if err != nil {
		return nil, fmt.Errorf("listing plan archives: %w", err)
	}
	var objects []Object
	for _, entry := range entries {
		info, err := entry.Info()
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("listing plan archives: %w", err)
		}
		key := path.Join(planKeyDir, entry.Name())
		if info.Mode().IsRegular() && checkKey(strings.TrimSuffix(key, tmpSuffix)) == nil {
			objects = append(objects, Object{Key: key, ModifiedAt: info.ModTime()})
		}
	}
	return objects, nil
}

// orphanGrace protects an archive whose row is not committed yet. Save writes
// the row right after the object, so an older object without a row is garbage.
const orphanGrace = time.Hour

// StoredKeys lists the archives that saved plans name.
type StoredKeys interface {
	PlanStorageKeys() ([]string, error)
}

// CleanupJob deletes stored archives that no saved plan names. Rows are deleted
// in database transactions that cannot include the store, and a failed save
// can leave an object behind. Both cases end here. It runs on the scheduled
// executor, on every server; deletes are idempotent.
type CleanupJob struct {
	Store   Store
	Records StoredKeys
	Now     func() time.Time
	Logger  logging.SimpleLogging
}

func (j *CleanupJob) Run() {
	// List before reading the rows: an archive listed here either has its row
	// by the time the rows are read, or is younger than the grace period.
	objects, err := j.Store.List()
	if err != nil {
		j.Logger.Err("listing stored plan archives: %v", err)
		return
	}
	keys, err := j.Records.PlanStorageKeys()
	if err != nil {
		j.Logger.Err("reading saved plan archive keys: %v", err)
		return
	}
	named := make(map[string]bool, len(keys))
	for _, key := range keys {
		named[key] = true
	}
	cutoff := j.Now().Add(-orphanGrace)
	for _, object := range objects {
		if named[object.Key] || object.ModifiedAt.After(cutoff) {
			continue
		}
		if err := j.Store.Delete(object.Key); err != nil {
			j.Logger.Err("deleting unused plan archive %q: %v", object.Key, err)
		}
	}
}
