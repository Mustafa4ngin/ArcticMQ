package broker

import (
	"strings"
	"sync"
)

type RoutePattern struct {
	Pattern  string
	Parts    []string
	HasWild  bool
}

type Router struct {
	mu     sync.RWMutex
	routes map[string][]*RouteEntry
	exact  map[string][]*RouteEntry
}

type RouteEntry struct {
	Pattern    RoutePattern
	SubscriberID string
	Callback   func(topic string)
}

func NewRouter() *Router {
	return &Router{
		routes: make(map[string][]*RouteEntry),
		exact:  make(map[string][]*RouteEntry),
	}
}

func ParsePattern(pattern string) RoutePattern {
	parts := strings.Split(pattern, ".")
	hasWild := false
	for _, p := range parts {
		if p == "*" || p == ">" {
			hasWild = true
			break
		}
	}
	return RoutePattern{
		Pattern: pattern,
		Parts:   parts,
		HasWild: hasWild,
	}
}

func (r *Router) AddRoute(subscriberID, pattern string, cb func(string)) {
	r.mu.Lock()
	defer r.mu.Unlock()

	rp := ParsePattern(pattern)
	entry := &RouteEntry{
		Pattern:      rp,
		SubscriberID: subscriberID,
		Callback:     cb,
	}

	if rp.HasWild {
		r.routes[pattern] = append(r.routes[pattern], entry)
	} else {
		r.exact[pattern] = append(r.exact[pattern], entry)
	}
}

func (r *Router) RemoveRoute(subscriberID, pattern string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	rp := ParsePattern(pattern)
	var target map[string][]*RouteEntry
	if rp.HasWild {
		target = r.routes
	} else {
		target = r.exact
	}

	entries, ok := target[pattern]
	if !ok {
		return false
	}

	for i, e := range entries {
		if e.SubscriberID == subscriberID {
			target[pattern] = append(entries[:i], entries[i+1:]...)
			if len(target[pattern]) == 0 {
				delete(target, pattern)
			}
			return true
		}
	}
	return false
}

func (r *Router) Match(topic string) []*RouteEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var matches []*RouteEntry

	if entries, ok := r.exact[topic]; ok {
		matches = append(matches, entries...)
	}

	topicParts := strings.Split(topic, ".")
	for _, entries := range r.routes {
		for _, entry := range entries {
			if matchPattern(entry.Pattern.Parts, topicParts) {
				matches = append(matches, entry)
			}
		}
	}

	return matches
}

func (r *Router) RouteCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()

	count := 0
	for _, entries := range r.exact {
		count += len(entries)
	}
	for _, entries := range r.routes {
		count += len(entries)
	}
	return count
}

func matchPattern(pattern, topic []string) bool {
	pi, ti := 0, 0

	for pi < len(pattern) && ti < len(topic) {
		if pattern[pi] == ">" {
			return true
		}
		if pattern[pi] == "*" {
			pi++
			ti++
			continue
		}
		if pattern[pi] != topic[ti] {
			return false
		}
		pi++
		ti++
	}

	if pi < len(pattern) && pattern[pi] == ">" {
		return true
	}

	return pi == len(pattern) && ti == len(topic)
}