// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/launix-de/stqr-storage/volume"
)

// volumeLocation is the only admission of an administrator-supplied volume
// location. A volume is either a discovered, unmounted and unclaimed system
// blockdevice (by its path or a stable alias) or a regular file directly inside
// VOLUMES_DIR. A file is named relative to VOLUMES_DIR without a separator or
// "..", or by the absolute path of exactly that entry. Nothing else can make
// the node create, format, lock or open a file elsewhere.
func (s *Server) volumeLocation(location string) (path string, device bool, err error) {
	if location == "" {
		return "", false, fail(400, "a volume location is required")
	}
	dir, err := filepath.Abs(s.volumesDir)
	if err != nil {
		return "", false, err
	}
	name := location
	if strings.ContainsAny(location, `/\`) {
		if devicePath, ok, err := s.discoveredBlockdevice(location); err != nil || ok {
			return devicePath, ok, err
		}
		if !filepath.IsAbs(location) || filepath.Clean(location) != location || filepath.Dir(location) != dir {
			return "", false, fail(400, "a volume must be an unmounted blockdevice or a file directly inside VOLUMES_DIR")
		}
		name = filepath.Base(location)
	}
	if !validName.MatchString(name) || strings.Contains(name, "..") {
		return "", false, fail(400, "a volume file name must not contain '/' or '..'")
	}
	path = filepath.Join(dir, name)
	if st, err := os.Lstat(path); err == nil && !st.Mode().IsRegular() {
		return "", false, fail(400, "a volume file must be a regular file, not a symlink or device")
	} else if err != nil && !os.IsNotExist(err) {
		return "", false, err
	}
	return path, false, nil
}

// discoveredBlockdevice matches exact discovery strings only. Discovery already
// excludes mounted, swap, holder-claimed and locked devices; opening rechecks.
func (s *Server) discoveredBlockdevice(location string) (string, bool, error) {
	candidates, err := volume.ListBlockdevices(s.volumesDir)
	if err != nil {
		return "", false, err
	}
	for _, candidate := range candidates {
		if candidate.Type == "file" {
			continue
		}
		if candidate.Path == location {
			return candidate.Path, true, nil
		}
		for _, alias := range candidate.Aliases {
			if alias == location {
				return candidate.Path, true, nil
			}
		}
	}
	return "", false, nil
}
