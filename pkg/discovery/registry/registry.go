package registry

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrServiceNotFound = errors.New("registry: service node not found")
	ErrNoHealthyNodes  = errors.New("registry: no healthy instances available")
)

type Node struct {
	ID        string            `json:"id"`
	Service   string            `json:"service"`
	Address   string            `json:"address"`
	Port      int               `json:"port"`
	Metadata  map[string]string `json:"metadata"`
	Healthy   bool              `json:"healthy"`
	Heartbeat time.Time         `json:"heartbeat"`
}

type Registry struct {
	mu       sync.RWMutex
	services map[string][]*Node
	ttl      time.Duration
	counter  atomic.Uint64
}

func NewRegistry(ttl time.Duration) *Registry {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	return &Registry{
		services: make(map[string][]*Node),
		ttl:      ttl,
	}
}

func (r *Registry) Register(node *Node) {
	r.mu.Lock()
	defer r.mu.Unlock()

	node.Healthy = true
	node.Heartbeat = time.Now()

	nodes := r.services[node.Service]
	for i, n := range nodes {
		if n.ID == node.ID {
			nodes[i] = node
			return
		}
	}
	r.services[node.Service] = append(nodes, node)
}

func (r *Registry) Deregister(service, nodeID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	nodes, ok := r.services[service]
	if !ok {
		return ErrServiceNotFound
	}

	for i, n := range nodes {
		if n.ID == nodeID {
			r.services[service] = append(nodes[:i], nodes[i+1:]...)
			return nil
		}
	}
	return ErrServiceNotFound
}

func (r *Registry) NextRoundRobin(service string) (*Node, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	nodes := r.services[service]
	var healthy []*Node
	now := time.Now()

	for _, n := range nodes {
		if n.Healthy && now.Sub(n.Heartbeat) <= r.ttl {
			healthy = append(healthy, n)
		}
	}

	if len(healthy) == 0 {
		return nil, ErrNoHealthyNodes
	}

	idx := r.counter.Add(1) % uint64(len(healthy))
	return healthy[idx], nil
}
