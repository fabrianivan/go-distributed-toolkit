package lru

import (
	"container/list"
	"sync"
)

type Entry[K comparable, V any] struct {
	key   K
	value V
}

type Cache[K comparable, V any] struct {
	mu         sync.RWMutex
	capacity   int
	items      map[K]*list.Element
	evictList  *list.List
	onEviction func(key K, value V)
}

func New[K comparable, V any](capacity int, onEvict func(key K, value V)) *Cache[K, V] {
	if capacity <= 0 {
		capacity = 128
	}
	return &Cache[K, V]{
		capacity:   capacity,
		items:      make(map[K]*list.Element, capacity),
		evictList:  list.New(),
		onEviction: onEvict,
	}
}

func (c *Cache[K, V]) Set(key K, value V) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.items[key]; ok {
		c.evictList.MoveToFront(elem)
		elem.Value.(*Entry[K, V]).value = value
		return
	}

	if c.evictList.Len() >= c.capacity {
		c.evictOldest()
	}

	entry := &Entry[K, V]{key: key, value: value}
	elem := c.evictList.PushFront(entry)
	c.items[key] = elem
}

func (c *Cache[K, V]) Get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.items[key]; ok {
		c.evictList.MoveToFront(elem)
		return elem.Value.(*Entry[K, V]).value, true
	}

	var zero V
	return zero, false
}

func (c *Cache[K, V]) Delete(key K) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.items[key]; ok {
		c.evict(elem)
		return true
	}
	return false
}

func (c *Cache[K, V]) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.evictList.Len()
}

func (c *Cache[K, V]) evictOldest() {
	elem := c.evictList.Back()
	if elem != nil {
		c.evict(elem)
	}
}

func (c *Cache[K, V]) evict(elem *list.Element) {
	c.evictList.Remove(elem)
	entry := elem.Value.(*Entry[K, V])
	delete(c.items, entry.key)
	if c.onEviction != nil {
		c.onEviction(entry.key, entry.value)
	}
}
