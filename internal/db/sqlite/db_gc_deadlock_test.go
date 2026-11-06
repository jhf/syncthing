// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package sqlite

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
)

// dropOldDeletedLocked is called by gcLiveChunks with updateLock
// already held. When the need tables are built it must not re-acquire that
// mutex: sync.Mutex is not reentrant,
// so re-locking self-deadlocks the GC service while it keeps holding the
// lock, and every later folderDB.Update (folder scans, incoming index
// updates) wedges behind it. Observed live on yarlung 2026-10-12: a
// connection whose dispatcherLoop was parked in Update when the peer went
// away could not finish internalClose (it waits for the dispatcher), so
// model.Closed never ran — a phantom "primary" connection with frozen
// counters and no kernel socket.
//
// Teeth: with the re-lock present the GC call never returns and the test
// fails on timeout.
func TestGCDeletedWithNeedTrackingDoesNotSelfDeadlock(t *testing.T) {
	t.Parallel()

	sdb, err := Open(t.TempDir(), WithDeleteRetention(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := sdb.Close(); err != nil {
			t.Fatal(err)
		}
	}()

	fdb, err := sdb.getFolderDB(folderID, true)
	if err != nil {
		t.Fatal(err)
	}
	fdb.needBuilt.Store(true)

	file := genFile("f", 1, 1)
	file.SetDeleted(1)
	if err := sdb.Update(folderID, protocol.DeviceID{1}, []protocol.FileInfo{file}); err != nil {
		t.Fatal(err)
	}
	var seqs []int64
	if err := fdb.sql.Select(&seqs, `SELECT sequence FROM files`); err != nil {
		t.Fatal(err)
	}

	// Production call pattern: gcLiveBatch holds updateLock.
	fdb.updateLock.Lock()
	defer fdb.updateLock.Unlock()

	done := make(chan error, 1)
	go func() {
		n, err := dropOldDeletedLocked(context.Background(), fdb, time.Now().Add(time.Hour).UnixNano(), seqs)
		if err == nil && n != 1 {
			err = fmt.Errorf("dropped %d rows, want 1", n)
		}
		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("dropOldDeletedLocked deadlocked: it must not re-acquire updateLock")
	}
}
