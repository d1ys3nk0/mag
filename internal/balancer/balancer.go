// Package balancer tracks the next member for each group.
package balancer

type RoundRobin struct{ next map[string]int }

func New() *RoundRobin                                        { return &RoundRobin{next: make(map[string]int)} }
func (b *RoundRobin) Start(group string, count int) int       { return b.next[group] % count }
func (b *RoundRobin) Selected(group string, index, count int) { b.next[group] = (index + 1) % count }
