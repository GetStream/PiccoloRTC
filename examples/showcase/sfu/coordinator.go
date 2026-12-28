package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"
)

const (
	handoverOverlapDuration = 200 * time.Millisecond
	defaultLeaseTTL         = 30 * time.Second
)

type MigrationPlan struct {
	LeaseID     string
	Assignments map[string]string // sessionID -> targetNodeID
}

type Coordinator interface {
	PlanMigration(ctx context.Context, h *Hub, sessionIDs []string, excludeNodeID, forcedTargetID string) (MigrationPlan, error)
	CommitMigration(leaseID, sessionID, targetNodeID string)
	AbortMigration(leaseID string, sessionIDs ...string)
}

type StreamReplicator interface {
	PrewarmNode(ctx context.Context, h *Hub, targetNodeID string) error
}

type migrationLease struct {
	assignments map[string]string
	expiresAt   time.Time
}

type LoadBalancedCoordinator struct {
	mu      sync.Mutex
	nextSeq uint64
	leases  map[string]*migrationLease
}

func NewLoadBalancedCoordinator() *LoadBalancedCoordinator {
	return &LoadBalancedCoordinator{leases: make(map[string]*migrationLease)}
}

func (c *LoadBalancedCoordinator) pruneLocked(now time.Time) {
	for id, l := range c.leases {
		if !l.expiresAt.IsZero() && now.After(l.expiresAt) {
			delete(c.leases, id)
		}
	}
}

func (c *LoadBalancedCoordinator) PlanMigration(_ context.Context, h *Hub, sessionIDs []string, excludeNodeID, forcedTargetID string) (MigrationPlan, error) {
	if len(sessionIDs) > maxParticipants {
		return MigrationPlan{}, errors.New("too many sessions")
	}
	if len(sessionIDs) == 0 {
		return MigrationPlan{}, errors.New("no sessions to migrate")
	}
	h.mu.Lock()
	counts := make(map[string]int, len(h.nodes))
	for _, s := range h.sessions {
		if !s.closed {
			counts[s.nodeID]++
		}
	}
	var candidates []string
	if forcedTargetID != "" && forcedTargetID != "auto" {
		if h.nodes[forcedTargetID] == nil {
			h.mu.Unlock()
			return MigrationPlan{}, fmt.Errorf("unknown target node %q", forcedTargetID)
		}
		candidates = []string{forcedTargetID}
	} else {
		for _, id := range h.nodeOrder {
			if id != excludeNodeID {
				candidates = append(candidates, id)
			}
		}
	}
	h.mu.Unlock()
	if len(candidates) == 0 {
		return MigrationPlan{}, errors.New("no eligible target SFU nodes")
	}

	assignments := make(map[string]string, len(sessionIDs))
	for _, sid := range sessionIDs {
		best := candidates[0]
		for _, id := range candidates[1:] {
			if counts[id] < counts[best] {
				best = id
			}
		}
		assignments[sid] = best
		counts[best]++
	}
	c.mu.Lock()
	now := time.Now()
	c.pruneLocked(now)
	if len(c.leases) >= 4*maxParticipants {
		c.mu.Unlock()
		return MigrationPlan{}, errors.New("too many pending migrations")
	}
	c.nextSeq++
	leaseID := fmt.Sprintf("lease-%d", c.nextSeq)
	c.leases[leaseID] = &migrationLease{assignments: maps.Clone(assignments), expiresAt: now.Add(defaultLeaseTTL)}
	c.mu.Unlock()
	return MigrationPlan{LeaseID: leaseID, Assignments: assignments}, nil
}

func (c *LoadBalancedCoordinator) CommitMigration(leaseID, sessionID, targetNodeID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneLocked(time.Now())
	remove := func(id string, l *migrationLease) {
		delete(l.assignments, sessionID)
		if len(l.assignments) == 0 {
			delete(c.leases, id)
		}
	}
	if leaseID != "" {
		if l := c.leases[leaseID]; l != nil {
			remove(leaseID, l)
		}
		return
	}
	for id, l := range c.leases {
		if tgt, ok := l.assignments[sessionID]; ok && (targetNodeID == "" || tgt == targetNodeID) {
			remove(id, l)
		}
	}
}

func (c *LoadBalancedCoordinator) AbortMigration(leaseID string, sessionIDs ...string) {
	c.mu.Lock()
	if len(sessionIDs) == 0 {
		delete(c.leases, leaseID)
	} else if l := c.leases[leaseID]; l != nil {
		for _, sid := range sessionIDs {
			delete(l.assignments, sid)
		}
		if len(l.assignments) == 0 {
			delete(c.leases, leaseID)
		}
	}
	c.mu.Unlock()
}

type LocalStreamReplicator struct{}

func (LocalStreamReplicator) PrewarmNode(_ context.Context, h *Hub, targetNodeID string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	node := h.nodes[targetNodeID]
	if node == nil {
		return fmt.Errorf("unknown prewarm node %q", targetNodeID)
	}
	repl := make(map[string]uint32, len(h.sessions))
	for _, s := range h.sessions {
		if s.closed {
			continue
		}
		for _, tr := range s.tracks {
			if tr != nil && tr.TrackId != 0 {
				ssrc, _ := trackSSRC(s, tr)
				repl[fmt.Sprintf("%s:%d", s.sessionID, tr.TrackId)] = ssrc
			}
		}
	}
	node.replicatedTracks = repl
	h.prewarmsCompleted.Add(1)
	return nil
}

type continuityStatusJSON struct {
	PrewarmsCompleted   uint64 `json:"prewarms_completed"`
	MigrationsCompleted uint64 `json:"migrations_completed"`
	UplinkDupsDeduped   uint64 `json:"uplink_dups_deduped"`
}
