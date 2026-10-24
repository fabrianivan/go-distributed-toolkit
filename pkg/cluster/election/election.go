package election

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type Role string

const (
	RoleFollower  Role = "FOLLOWER"
	RoleCandidate Role = "CANDIDATE"
	RoleLeader    Role = "LEADER"
)

type NodeState struct {
	mu           sync.RWMutex
	nodeID       string
	term         uint64
	role         Role
	leaderID     string
	votedFor     string
	heartbeatDur time.Duration
	lastActivity time.Time
	isAlive      atomic.Bool
}

func NewNode(id string, heartbeatDur time.Duration) *NodeState {
	n := &NodeState{
		nodeID:       id,
		role:         RoleFollower,
		heartbeatDur: heartbeatDur,
		lastActivity: time.Now(),
	}
	n.isAlive.Store(true)
	return n
}

func (n *NodeState) Role() Role {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.role
}

func (n *NodeState) Term() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.term
}

func (n *NodeState) BecomeCandidate() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.term++
	n.role = RoleCandidate
	n.votedFor = n.nodeID
	n.lastActivity = time.Now()
}

func (n *NodeState) BecomeLeader() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.role = RoleLeader
	n.leaderID = n.nodeID
	n.lastActivity = time.Now()
}

func (n *NodeState) ReceiveHeartbeat(leaderID string, term uint64) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if term >= n.term {
		n.term = term
		n.role = RoleFollower
		n.leaderID = leaderID
		n.lastActivity = time.Now()
		return true
	}
	return false
}

func (n *NodeState) RunElectionLoop(ctx context.Context, clusterSize int) {
	ticker := time.NewTicker(n.heartbeatDur)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n.mu.RLock()
			elapsed := time.Since(n.lastActivity)
			role := n.role
			n.mu.RUnlock()

			if role != RoleLeader && elapsed > n.heartbeatDur*2 {
				n.BecomeCandidate()
				// Quorum check
				if clusterSize/2+1 <= 1 {
					n.BecomeLeader()
				}
			}
		}
	}
}
