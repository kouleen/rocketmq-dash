package rocketmq

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// ErrNoServer means none of the configured NameServers could be reached.
var ErrNoServer = errors.New("no reachable rocketmq nameserver")

// Client is a minimal Remoting client. Connections are pooled per
// host:port and lazily established; the pool is safe for concurrent use.
type Client struct {
	timeout time.Duration
	dialer  net.Dialer

	mu    sync.Mutex
	conns map[string]*pooledConn
	seq   atomic.Int32
}

// pooledConn pairs a live TCP connection with a write lock because a single
// Remoting connection may be shared by concurrent goroutines.
type pooledConn struct {
	conn net.Conn
	mu   sync.Mutex
}

// NewClient creates a Remoting client with the given per-RPC timeout.
func NewClient(timeout time.Duration) *Client {
	return &Client{
		timeout: timeout,
		dialer:  net.Dialer{Timeout: timeout},
		conns:   make(map[string]*pooledConn),
	}
}

// Close releases every pooled connection.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var firstErr error
	for addr, pc := range c.conns {
		if err := pc.conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(c.conns, addr)
	}
	return firstErr
}

// getConn returns a pooled connection, dialing on cache miss. A broken
// connection is evicted once so the next call redials transparently.
func (c *Client) getConn(addr string) (*pooledConn, error) {
	c.mu.Lock()
	pc, ok := c.conns[addr]
	c.mu.Unlock()
	if ok {
		return pc, nil
	}

	conn, err := c.dialer.Dial("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	pc = &pooledConn{conn: conn}

	c.mu.Lock()
	// Another goroutine may have won the dial race; keep the first one and
	// close our duplicate.
	if existing, ok := c.conns[addr]; ok {
		c.mu.Unlock()
		_ = conn.Close()
		return existing, nil
	}
	c.conns[addr] = pc
	c.mu.Unlock()
	return pc, nil
}

func (c *Client) dropConn(addr string, pc *pooledConn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.conns[addr]; ok && cur == pc {
		_ = pc.conn.Close()
		delete(c.conns, addr)
	}
}

// Invoke sends one command to addr and waits for the matching response.
// Opaque values are generated per call so concurrent requests on one
// connection cannot be confused.
func (c *Client) Invoke(addr string, code int, extFields map[string]string, body []byte) (*Command, error) {
	pc, err := c.getConn(addr)
	if err != nil {
		return nil, err
	}
	opaque := c.seq.Add(1)
	req := newRequest(opaque, code, extFields, body)
	frame, err := req.Encode()
	if err != nil {
		return nil, err
	}

	deadline := time.Now().Add(c.timeout)
	pc.mu.Lock()
	if err := pc.conn.SetDeadline(deadline); err != nil {
		pc.mu.Unlock()
		c.dropConn(addr, pc)
		return nil, err
	}
	if _, err := pc.conn.Write(frame); err != nil {
		pc.mu.Unlock()
		c.dropConn(addr, pc)
		return nil, fmt.Errorf("write to %s: %w", addr, err)
	}
	resp, err := DecodeFrame(pc.conn)
	pc.mu.Unlock()
	if err != nil {
		c.dropConn(addr, pc)
		return nil, fmt.Errorf("read from %s: %w", addr, err)
	}
	if resp.Opaque != opaque {
		return nil, fmt.Errorf("opaque mismatch: want %d got %d", opaque, resp.Opaque)
	}
	return resp, nil
}

// InvokeNameServer tries every configured NameServer in order until one
// answers successfully. It mirrors the official client's failover behavior.
func (c *Client) InvokeNameServer(addrs []string, code int, extFields map[string]string, body []byte) (*Command, error) {
	var lastErr error
	for _, addr := range addrs {
		resp, err := c.Invoke(addr, code, extFields, body)
		if err != nil {
			lastErr = err
			continue
		}
		if err := resp.CheckResponse(); err != nil {
			lastErr = err
			continue
		}
		return resp, nil
	}
	if lastErr == nil {
		lastErr = ErrNoServer
	}
	return nil, fmt.Errorf("%w: %v", ErrNoServer, lastErr)
}
