// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package connections

import (
	"errors"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
)

// trackerTestConn implements just enough of protocol.Connection for the
// deviceConnectionTracker tests. The embedded interface is never called
// directly; Close records the error it was given.
type trackerTestConn struct {
	protocol.Connection
	id       protocol.DeviceID
	priority int
	connID   string
	closed   chan error
}

func newTrackerTestConn(id protocol.DeviceID, priority int, connID string) *trackerTestConn {
	return &trackerTestConn{
		id:       id,
		priority: priority,
		connID:   connID,
		closed:   make(chan error, 1),
	}
}

func (c *trackerTestConn) DeviceID() protocol.DeviceID { return c.id }
func (c *trackerTestConn) Priority() int               { return c.priority }
func (c *trackerTestConn) ConnectionID() string        { return c.connID }
func (c *trackerTestConn) Close(err error)             { c.closed <- err }

func assertReplaced(t *testing.T, conn *trackerTestConn) {
	t.Helper()
	select {
	case err := <-conn.closed:
		if !errors.Is(err, errReplacingConnection) {
			t.Fatalf("connection %s closed with %v, want %v", conn.connID, err, errReplacingConnection)
		}
	case <-time.After(time.Second):
		t.Fatalf("connection %s was not closed", conn.connID)
	}
}

func assertNotReplaced(t *testing.T, conn *trackerTestConn) {
	t.Helper()
	select {
	case err := <-conn.closed:
		t.Fatalf("connection %s was unexpectedly closed with %v", conn.connID, err)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestAccountAddedConnectionUpgradeThreshold(t *testing.T) {
	deviceID := protocol.DeviceID{1}

	type existingConn struct {
		name       string
		priority   int
		wantClosed bool
	}

	tests := []struct {
		name             string
		existing         []existingConn
		newPriority      int
		upgradeThreshold int
	}{
		{
			// With the old sign (newPriority-upgradeThreshold) the new
			// connection itself fell below the cutoff and closed itself.
			name: "positive threshold does not close the new connection",
			existing: []existingConn{
				{"worse", 30, true},
			},
			newPriority:      10,
			upgradeThreshold: 2,
		},
		{
			name: "worse connection within threshold is kept",
			existing: []existingConn{
				{"equal", 10, false},
				{"within-threshold", 12, false},
			},
			newPriority:      10,
			upgradeThreshold: 2,
		},
		{
			name: "worse connection beyond threshold is closed",
			existing: []existingConn{
				{"equal", 10, false},
				{"beyond-threshold", 13, true},
			},
			newPriority:      10,
			upgradeThreshold: 2,
		},
		{
			name: "better existing connection is kept when new connection is worse",
			existing: []existingConn{
				{"better", 10, false},
			},
			newPriority:      30,
			upgradeThreshold: 2,
		},
		{
			name: "zero threshold closes only worse connections",
			existing: []existingConn{
				{"equal", 10, false},
				{"worse", 20, true},
			},
			newPriority:      10,
			upgradeThreshold: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tracker := &deviceConnectionTracker{
				connections:     make(map[protocol.DeviceID][]protocol.Connection),
				wantConnections: make(map[protocol.DeviceID]int),
			}
			existing := make([]*trackerTestConn, 0, len(tc.existing))
			for i, ec := range tc.existing {
				conn := newTrackerTestConn(deviceID, ec.priority, ec.name+"-"+string(rune('a'+i)))
				existing = append(existing, conn)
				tracker.connections[deviceID] = append(tracker.connections[deviceID], conn)
			}

			added := newTrackerTestConn(deviceID, tc.newPriority, "added")
			tracker.accountAddedConnection(added, protocol.Hello{NumConnections: len(existing) + 1}, tc.upgradeThreshold)

			for i, conn := range existing {
				if tc.existing[i].wantClosed {
					assertReplaced(t, conn)
				} else {
					assertNotReplaced(t, conn)
				}
			}
			assertNotReplaced(t, added)
		})
	}
}
