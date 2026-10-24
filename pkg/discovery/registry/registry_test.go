package registry

import (
	"testing"
	"time"
)

func TestRegistryRoundRobin(t *testing.T) {
	reg := NewRegistry(10 * time.Second)

	reg.Register(&Node{ID: "n1", Service: "user-svc", Address: "10.0.0.1", Port: 8080})
	reg.Register(&Node{ID: "n2", Service: "user-svc", Address: "10.0.0.2", Port: 8080})

	nFirst, err := reg.NextRoundRobin("user-svc")
	if err != nil {
		t.Fatalf("expected healthy node, got %v", err)
	}

	nSecond, err := reg.NextRoundRobin("user-svc")
	if err != nil {
		t.Fatalf("expected healthy node, got %v", err)
	}

	if nFirst.ID == nSecond.ID {
		t.Fatalf("expected round robin distribution across different nodes")
	}
}
