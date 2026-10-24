package election

import (
	"testing"
	"time"
)

func TestNodeStateTransitions(t *testing.T) {
	node := NewNode("node-alpha", 20*time.Millisecond)

	if node.Role() != RoleFollower {
		t.Fatalf("expected initial role Follower, got %s", node.Role())
	}

	node.BecomeCandidate()
	if node.Role() != RoleCandidate || node.Term() != 1 {
		t.Fatalf("expected candidate state with term 1")
	}

	node.BecomeLeader()
	if node.Role() != RoleLeader {
		t.Fatalf("expected leader state")
	}

	accepted := node.ReceiveHeartbeat("node-beta", 2)
	if !accepted || node.Role() != RoleFollower || node.Term() != 2 {
		t.Fatalf("expected step-down to follower on higher term heartbeat")
	}
}
