package xconn

import "sync"

// orderKey names a sequence of handler runs that must not overlap: one
// subscription's events, or one call's progressive invocations.
type orderKey struct {
	event bool
	id    int64
}

// ordered runs each key's jobs one at a time, in the order they were queued,
// while jobs of different keys run concurrently.
type ordered struct {
	mu     sync.Mutex
	queues map[orderKey][]func()
}

func (o *ordered) run(key orderKey, job func()) {
	o.mu.Lock()
	if o.queues == nil {
		o.queues = map[orderKey][]func(){}
	}

	// A key stays in the map while its goroutine runs, even with nothing queued.
	pending, running := o.queues[key]
	o.queues[key] = append(pending, job)
	o.mu.Unlock()

	if !running {
		go o.drain(key)
	}
}

func (o *ordered) drain(key orderKey) {
	finished := false
	defer func() {
		// A job that ends its goroutine (runtime.Goexit) must not strand the rest.
		if !finished {
			go o.drain(key)
		}
	}()

	for {
		o.mu.Lock()
		jobs := o.queues[key]
		if len(jobs) == 0 {
			delete(o.queues, key)
			o.mu.Unlock()
			finished = true
			return
		}

		job := jobs[0]
		jobs[0] = nil
		o.queues[key] = jobs[1:]
		o.mu.Unlock()

		job()
	}
}
