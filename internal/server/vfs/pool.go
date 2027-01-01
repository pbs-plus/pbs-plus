//go:build linux

package vfs

import (
	"strings"
	"sync"
)

type MemcachedKeyPool struct {
	pool sync.Pool
}

const memcachedKeyBuilderCap = 250

func NewMemcachedKeyPool() *MemcachedKeyPool {
	return &MemcachedKeyPool{
		pool: sync.Pool{
			New: func() any {
				b := &strings.Builder{}
				b.Grow(memcachedKeyBuilderCap)
				return b
			},
		},
	}
}

func (p *MemcachedKeyPool) Get() *strings.Builder {
	if b, ok := p.pool.Get().(*strings.Builder); ok {
		return b
	}
	b := &strings.Builder{}
	b.Grow(memcachedKeyBuilderCap)
	return b
}

func (p *MemcachedKeyPool) Put(b *strings.Builder) {
	b.Reset()
	p.pool.Put(b)
}
