package proxy

import (
	"net/http/httputil"
	"sync"
)

const defaultBufferSize = 32 * 1024

type syncBufferPool struct {
	pool sync.Pool
	size int
}

// NewBufferPool returns a sync.Pool-backed httputil.BufferPool for streaming copy reuse.
func NewBufferPool(size int) httputil.BufferPool {
	if size <= 0 {
		size = defaultBufferSize
	}
	p := &syncBufferPool{size: size}
	p.pool = sync.Pool{
		New: func() any {
			buf := make([]byte, p.size)
			return &buf
		},
	}
	return p
}

func (p *syncBufferPool) Get() []byte {
	bufPtr := p.pool.Get().(*[]byte)
	return *bufPtr
}

func (p *syncBufferPool) Put(b []byte) {
	if cap(b) < p.size {
		return
	}
	b = b[:p.size]
	p.pool.Put(&b)
}

