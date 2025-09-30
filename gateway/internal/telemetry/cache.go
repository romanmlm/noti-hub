package telemetry

import (
	"sort"
	"sync"
	"time"
)

type Item struct {
	Feed  string
	Value float64
	Ts    time.Time
}

type Cache struct {
	mu    sync.RWMutex
	items map[string]Item
}

func NewCache() *Cache {
	return &Cache{items: make(map[string]Item)}
}

func (c *Cache) Set(it Item) {
	c.mu.Lock()
	c.items[it.Feed] = it
	c.mu.Unlock()
}

func (c *Cache) Get(feed string) (Item, bool) {
	c.mu.RLock()
	it, ok := c.items[feed]
	c.mu.RUnlock()
	return it, ok
}

func (c *Cache) Feeds() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0, len(c.items))
	for k := range c.items {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
