package cache

import (
	"orders-demo/internal/model"
	"sync"
)

type Cache struct {
	mu sync.RWMutex
	m  map[string]model.Order
}

func New() *Cache { return &Cache{m: make(map[string]model.Order)} }

func (c *Cache) Get(id string) (model.Order, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	o, ok := c.m[id]
	return o, ok
}

func (c *Cache) Set(o model.Order) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.m[o.OrderUID] = o
}
