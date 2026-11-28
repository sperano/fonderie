package queue

import (
	"context"
	"sync"

	"github.com/sperano/fonderie/internal/store"
)

// changes tells the subscribers that the queues changed. Each subscriber
// holds at most one pending signal: a slow one reads the latest snapshot
// once instead of a backlog.
type changes struct {
	mu   sync.Mutex
	subs map[chan struct{}]struct{}
}

func (c *changes) subscribe() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.subs == nil {
		c.subs = map[chan struct{}]struct{}{}
	}
	c.subs[ch] = struct{}{}
	return ch, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.subs, ch)
	}
}

func (c *changes) publish() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for ch := range c.subs {
		select {
		case ch <- struct{}{}:
		default: // a signal is already pending
		}
	}
}

// Subscribe returns a channel that receives a signal after every change
// to the stored builds (a submit, a start, an end, a cancel, a retry), and
// the func that ends the subscription. The channel holds one signal: the
// changes made while one is pending fold into it. It is never closed.
func (s *Scheduler) Subscribe() (<-chan struct{}, func()) {
	return s.changes.subscribe()
}

// notifyingStore publishes a change after every successful write.
type notifyingStore struct {
	Store
	changed func()
}

func (n notifyingStore) Insert(ctx context.Context, b store.Build) error {
	if err := n.Store.Insert(ctx, b); err != nil {
		return err
	}
	n.changed()
	return nil
}

func (n notifyingStore) Update(ctx context.Context, b store.Build) error {
	if err := n.Store.Update(ctx, b); err != nil {
		return err
	}
	n.changed()
	return nil
}
