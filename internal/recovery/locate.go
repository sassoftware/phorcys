// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package recovery

import (
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"regexp"

	"github.com/DeedleFake/etf"
	"github.com/sassoftware/phorcys/internal/common"
)

// resourcePattern matches the Erlang resource tuple in a ra 'config' file:
//
//	{resource,<<"VHOST">>,queue,<<"QUEUENAME">>}
var resourcePattern = regexp.MustCompile(`\{resource,<<"([^"]*)">>,[^,]*,<<"([^"]*)">>}`)

// FindQueueDirectory returns the absolute disk path for the given vhost/queue pair.
func FindQueueDirectory(quorumBasePath, targetVHost, targetQueue string) (string, error) {
	locations, err := ScanAllQuorumDirectories(quorumBasePath)
	if err != nil {
		return "", err
	}
	for path, qd := range locations {
		if qd.VHost == targetVHost && qd.Name == targetQueue {
			return path, nil
		}
	}
	return "", fmt.Errorf("directory not found for vhost: %s, queue: %s", targetVHost, targetQueue)
}

// ScanAllQuorumDirectories reads every subfolder in quorumBasePath and extracts queue identity
// from the plain-text Erlang 'config' file written by the ra library inside each directory.
func ScanAllQuorumDirectories(quorumBasePath string) (map[string]*common.QueueDef, error) {
	return scanQueueDirectories(quorumBasePath, false, false)
}

// ScanBackupDirectories walks backupBaseDir recursively and returns every directory
// containing a ra 'config' file with a queue resource tuple.
func ScanBackupDirectories(backupBaseDir string) (map[string]*common.QueueDef, error) {
	return scanQueueDirectories(backupBaseDir, true, true)
}

// scanQueueDirectories walks baseDir and returns every directory containing a ra 'config'
// file with a queue resource tuple. A matched directory is not descended into, since its
// subdirectories (e.g. wal/) belong to that queue. Results are in lexical path order.
// If checkState is true, the function will also check for a valid recovery state file in
// each matched directory. If the recovery state is missing or invalid, the backup directory
// will be removed.
func scanQueueDirectories(baseDir string, missingOk bool, checkState bool) (map[string]*common.QueueDef, error) {
	if _, err := os.Stat(baseDir); err != nil {
		if missingOk && errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to read directory: %w", err)
	}

	locations := make(map[string]*common.QueueDef)
	err := filepath.WalkDir(baseDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if path == baseDir {
				return fmt.Errorf("failed to read directory: %w", err)
			}
			log.Printf("[Recovery] WARNING: skipping unreadable path under directory %s: %v", path, err)
			if d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if !d.IsDir() {
			return nil
		}
		configBytes, err := os.ReadFile(filepath.Join(path, "config"))
		if err != nil {
			return nil
		}
		vhost, queueName, found := extractQueueMetadata(configBytes)
		if !found {
			return nil
		}
		if checkState {
			err = reconcileBackupState(baseDir, vhost, queueName, path)
			if err != nil {
				return err
			}
		}
		locations[path] = &common.QueueDef{
			VHost: vhost,
			Name:  queueName,
		}
		return fs.SkipDir
	})
	if err != nil {
		return nil, err
	}
	return locations, nil
}

// reconcileBackupState checks whether a valid recovery state file exists for the given
// vhost/queue under baseDir. If one is found, the backup directory is left in place. Otherwise,
// the recovery state is missing or invalid, so the stale backup directory (path) is removed.
func reconcileBackupState(baseDir string, vhost string, queueName string, path string) error {
	rs, err := LoadRecoveryState(baseDir, vhost, queueName)
	if err != nil {
		log.Printf("[Recovery] Failed to load recovery state for %s: %v", queueName, err)
		return err
	}
	// Does the recovery state file exist and is valid? If so, we are done.
	if rs != nil {
		log.Printf("[Recovery] Found recovery state for %s", queueName)
		return nil
	}
	// If the recovery state file is missing or invalid, delete the backup directory
	err = os.RemoveAll(path)
	if err != nil {
		log.Printf("[Recovery] Failed to remove backup directory %s: %v", path, err)
		return err
	}
	log.Printf("[Recovery] Removed backup dir %s", path)
	return nil
}

// extractQueueMetadata parses the ra 'config' text file and returns the vhost and queue name
// by matching the {resource,<<"vhost">>,queue,<<"name">>} pattern.
func extractQueueMetadata(config []byte) (string, string, bool) {
	m := resourcePattern.FindSubmatch(config)
	if m == nil {
		return "", "", false
	}
	return string(m[1]), string(m[2]), true
}

// convertToString normalises the three ways RabbitMQ can encode a string in ETF.
// Retained for use by unit tests.
func convertToString(val any) (string, bool) {
	switch v := val.(type) {
	case []byte:
		return string(v), true
	case string:
		return v, true
	case etf.Atom:
		return string(v), true
	default:
		return "", false
	}
}
