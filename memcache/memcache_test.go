/*
Copyright 2011 Google Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package memcache provides a client for the memcached cache server.
package memcache

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLegalKey(t *testing.T) {
	for name, tc := range map[string]struct {
		key   string
		legal bool
	}{
		"whitespace": {
			key:   "some thing",
			legal: false,
		},
		"too long": {
			key:   strings.Repeat("a", 251),
			legal: false,
		},
		"invalid char": {
			key:   "foo\x7F",
			legal: false,
		},
		"valid": {
			key:   "something-1",
			legal: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.legal, LegalKey(tc.key), "key %q was not validated correctly", tc.key)
		})
	}
}

func startServer(t testing.TB, host string, port int) {
	cmd := exec.Command("memcached", "-p", strconv.Itoa(port))
	require.NoError(t, cmd.Start(), "unable to start memcached server on port %d", port)

	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	dialAddr := net.JoinHostPort(host, strconv.Itoa(port))
	waitForServer(t, dialAddr, 5*time.Second)
	prepareServer(t, dialAddr)
}

func waitForServer(t testing.TB, dialAddr string, timeout time.Duration) {
	const step = 100 * time.Millisecond
	waited := time.Duration(0)

	for waited < timeout {
		c, err := net.Dial("tcp", dialAddr)
		if err == nil {
			_ = c.Close()
			return
		}

		time.Sleep(step)
		waited += step
	}

	require.Failf(t, "gave up waiting for memcached", "gave up after %s", timeout)
}

func prepareServer(t testing.TB, dialAddr string) {
	c, err := net.Dial("tcp", dialAddr)
	require.NoError(t, err, "unable to connect to memcached %s to prepare", dialAddr)
	_, _ = c.Write([]byte("flush_all\r\n"))
	_ = c.Close()
}

func TestLocalhost(t *testing.T) {
	startServer(t, "localhost", 11221)

	c := New(net.JoinHostPort("localhost", strconv.Itoa(11221)))
	t.Cleanup(c.Close)

	testWithClient(t, c)
}

func TestStripedServers(t *testing.T) {
	startServer(t, "localhost", 11221)
	startServer(t, "localhost", 11231)

	dialAddr1 := net.JoinHostPort("localhost", strconv.Itoa(11221))
	dialAddr2 := net.JoinHostPort("localhost", strconv.Itoa(11231))

	servers := &ServerList{}
	require.NoError(t, servers.SetServers(dialAddr1, dialAddr2), "unable to set servers in selector")

	c := NewStripedFromSelector(servers, 2)
	t.Cleanup(c.Close)

	testWithClient(t, c)
}

// Run the memcached binary as a child process and connect to its unix socket.
func TestUnixSocket(t *testing.T) {
	sock := path.Join(t.TempDir(), fmt.Sprintf("test-gomemcache-%d.sock", os.Getpid()))
	cmd := exec.Command("memcached", "-s", sock)
	require.NoError(t, cmd.Start(), "unable to start memcached server over unix socket %s", sock)
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	// Wait a bit for the socket to appear.
	for i := 0; i < 10; i++ {
		if _, err := os.Stat(sock); err == nil {
			break
		}
		time.Sleep(time.Duration(25*i) * time.Millisecond)
	}

	c := New(sock)
	t.Cleanup(c.Close)

	testWithClient(t, c)
}

func testWithClient(t *testing.T, c *Client) {
	t.Run("get and set", func(t *testing.T) {
		foo := &Item{Key: "foo", Value: []byte("fooval"), Flags: 123}
		require.NoError(t, c.Set(foo))
		require.NoError(t, c.Set(foo))

		it, err := c.Get("foo")
		require.NoError(t, err)
		assert.Equal(t, "foo", it.Key)
		assert.Equal(t, "fooval", string(it.Value))
		assert.Equal(t, uint32(123), it.Flags)
	})

	t.Run("get and set unicode key", func(t *testing.T) {
		quxKey := "Hello_世界"
		qux := &Item{Key: quxKey, Value: []byte("hello world")}
		require.NoError(t, c.Set(qux))

		it, err := c.Get(quxKey)
		require.NoError(t, err)
		assert.Equal(t, quxKey, it.Key)
		assert.Equal(t, "hello world", string(it.Value))
	})

	t.Run("get and set zero-length item", func(t *testing.T) {
		foo := &Item{Key: "zerofoo"} // memcached allows values of zero length
		require.NoError(t, c.Set(foo))
		require.NoError(t, c.Set(foo))

		it, err := c.Get("zerofoo")
		require.NoError(t, err)
		assert.Equal(t, "zerofoo", it.Key)
		assert.Empty(t, it.Value)
		assert.Zero(t, it.Flags)
	})

	t.Run("set malformed keys", func(t *testing.T) {
		malFormed := &Item{Key: "foo bar", Value: []byte("foobarval")}
		assert.ErrorIs(t, c.Set(malFormed), ErrMalformedKey)

		malFormed = &Item{Key: "foo" + string(rune(0x7f)), Value: []byte("foobarval")}
		assert.ErrorIs(t, c.Set(malFormed), ErrMalformedKey)
	})

	t.Run("add", func(t *testing.T) {
		bar := &Item{Key: "bar", Value: []byte("barval")}
		require.NoError(t, c.Add(bar))
		require.ErrorIs(t, c.Add(bar), ErrNotStored)
	})

	t.Run("replace", func(t *testing.T) {
		baz := &Item{Key: "baz", Value: []byte("bazvalue")}
		require.ErrorIs(t, c.Replace(baz), ErrNotStored)

		bar := &Item{Key: "bar", Value: []byte("barval")}
		require.NoError(t, c.Replace(bar))
	})

	t.Run("getmulti", func(t *testing.T) {
		m, err := c.GetMulti(context.Background(), []string{"foo", "bar"})
		require.NoError(t, err)
		assert.Len(t, m, 2)
		require.Contains(t, m, "foo")
		require.Contains(t, m, "bar")
		assert.Equal(t, "fooval", string(m["foo"].Value))
		assert.Equal(t, "barval", string(m["bar"].Value))
	})

	t.Run("getmulti context cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		m, err := c.GetMulti(ctx, []string{"foo", "bar"})
		assert.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, m)
	})

	t.Run("getmulti doesn't allocate after context cancellation", func(t *testing.T) {
		require.NoError(t, c.Set(&Item{Key: "large1", Value: make([]byte, 1000)}))

		// Fetch more keys to increase the chance of the cancellation happening during fetching.
		requestedKeys := slices.Repeat([]string{"large1"}, 1000)

		var avgRequestDuration time.Duration
		{
			// Run the query a few times to choose a realistic timeout
			startTime := time.Now()
			for i := 0; i < 5; i++ {
				_, _ = c.GetMulti(context.Background(), requestedKeys)
			}
			avgRequestDuration = time.Since(startTime) / 5
		}

		requestTimeout := avgRequestDuration * 2
		t.Logf("Average GetMulti duration %s; choosing max timeout of %s", avgRequestDuration, requestTimeout)

		for i := 0; i < 100; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rand.Int63n(int64(requestTimeout))))
			t.Cleanup(cancel)
			allowedAllocations := &atomic.Bool{}
			allowedAllocations.Store(true)

			allocator := &mockAllocator{get: func(sz int) *[]byte {
				time.Sleep(10 * time.Microsecond) // Slow down allocation to make the
				assert.True(t, allowedAllocations.Load(), "GetMulti allocated memory after context was cancelled")
				s := make([]byte, sz)
				return &s
			}}

			start := time.Now()
			_, _ = c.GetMulti(ctx, requestedKeys, WithAllocator(allocator))
			allowedAllocations.Store(false)
			t.Logf("GetMulti took %v (cancelled: %t)", time.Since(start), ctx.Err() != nil)
		}
	})

	t.Run("getmulti context cancellation during response parsing", func(t *testing.T) {
		// Set up items with some data
		require.NoError(t, c.Set(&Item{Key: "large1", Value: make([]byte, 1000)}))
		require.NoError(t, c.Set(&Item{Key: "large2", Value: make([]byte, 1000)}))

		ctx, cancel := context.WithCancel(context.Background())

		// Start GetMulti in a goroutine
		resultCh := make(chan map[string]*Item, 1)
		errCh := make(chan error, 1)
		go func() {
			m, err := c.GetMulti(ctx, []string{"large1", "large2"})
			resultCh <- m
			errCh <- err
		}()

		// Cancel context immediately to trigger cancellation during parsing
		cancel()

		// Should get cancelled context error
		err := <-errCh
		m := <-resultCh

		assert.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, m)

		// Connection should still be usable - test with a simple get
		_, err = c.Get("foo")
		if err != nil {
			assert.ErrorIs(t, err, ErrCacheMiss, "connection should be usable after cancelled GetMulti")
		}
	})

	t.Run("setmulti", func(t *testing.T) {
		const numItems = 64
		items := getItems(numItems)

		res, err := c.SetMulti(items, 4)
		require.NoError(t, err)
		require.Equal(t, numItems, res.Stored)
		require.Zero(t, res.Failed, "res: %+v", res)
		require.Zero(t, res.Rejected, "res: %+v", res)

		for _, item := range items {
			read, err := c.Get(item.Key)
			require.NoError(t, err, "failed to fetch stored %q", item.Key)
			require.Equal(t, item.Flags, read.Flags, "flags for %s not set", item.Key)
			require.Equal(t, item.Value, read.Value, "payload for %s does not match expected value", item.Key)
		}
	})

	t.Run("setmulti malformed key", func(t *testing.T) {
		items := []*Item{
			{Key: "invalid key", Value: make([]byte, 128)},
			{Key: "key-2", Value: make([]byte, 128)},
		}

		res, err := c.SetMulti(items, 1)
		require.Equal(t, len(items), res.Rejected, "res: %+v", res)
		require.Error(t, err, "expected fatal error from SetMulti for invalid key: %+v", res)
	})

	t.Run("delete", func(t *testing.T) {
		require.NoError(t, c.Delete("foo"))
		_, err := c.Get("foo")
		require.ErrorIs(t, err, ErrCacheMiss)
	})

	t.Run("incr decr", func(t *testing.T) {
		require.NoError(t, c.Set(&Item{Key: "num", Value: []byte("42")}))
		n, err := c.Increment("num", 8)
		require.NoError(t, err)
		require.Equal(t, uint64(50), n)

		n, err = c.Decrement("num", 49)
		require.NoError(t, err)
		require.Equal(t, uint64(1), n)

		require.NoError(t, c.Delete("num"))
		_, err = c.Increment("num", 1)
		require.ErrorIs(t, err, ErrCacheMiss)

		require.NoError(t, c.Set(&Item{Key: "num", Value: []byte("not-numeric")}))
		_, err = c.Increment("num", 1)
		require.ErrorContains(t, err, "client error")
	})

	t.Run("delete all", func(t *testing.T) {
		require.NoError(t, c.DeleteAll())
		_, err := c.Get("bar")
		require.ErrorIs(t, err, ErrCacheMiss)
	})

	t.Run("ping", func(t *testing.T) {
		require.NoError(t, c.Ping())
	})

	t.Run("touch", func(t *testing.T) {
		testTouchWithClient(t, c)
	})

	t.Run("compare and swap", func(t *testing.T) {
		require.NoError(t, c.Set(&Item{Key: "cas", Value: []byte("v1")}))
		it, err := c.Get("cas")
		require.NoError(t, err)
		require.NotZero(t, it.CasID, "want the token returned by gets")

		// A CAS built from the token stores; it may change any field but Key.
		fresh := &Item{Key: "cas", Value: []byte("v2"), Expiration: 60, CasID: it.CasID}
		require.NoError(t, c.CompareAndSwap(fresh))

		// That store bumped the token, so the same token now conflicts.
		require.ErrorIs(t, c.CompareAndSwap(fresh), ErrCASConflict)

		// An item re-created under the same key has a new token too.
		require.NoError(t, c.Delete("cas"))
		require.NoError(t, c.Add(&Item{Key: "cas", Value: []byte("v3")}))
		require.ErrorIs(t, c.CompareAndSwap(fresh), ErrCASConflict)

		require.NoError(t, c.Delete("cas"))
		require.ErrorIs(t, c.CompareAndSwap(fresh), ErrCacheMiss)
	})

	t.Run("get with allocator", func(t *testing.T) {
		foo := &Item{Key: "foo", Value: []byte("fooval"), Flags: 123}
		require.NoError(t, c.Set(foo))

		alloc := newTestAllocator(len(foo.Value) + 2)
		it, err := c.Get("foo", WithAllocator(alloc))
		require.NoError(t, err)
		t.Cleanup(func() {
			alloc.Put(&it.Value)
		})

		assert.Equal(t, "foo", it.Key)
		assert.Equal(t, "fooval", string(it.Value))
		assert.Equal(t, 1, alloc.numGets)
	})
}

func testTouchWithClient(t *testing.T, c *Client) {
	const secondsToExpiry = int32(2)

	// We will set foo and bar to expire in 2 seconds, then we'll keep touching
	// foo every second
	// After 3 seconds, we expect foo to be available, and bar to be expired
	foo := &Item{Key: "foo", Value: []byte("fooval"), Expiration: secondsToExpiry}
	bar := &Item{Key: "bar", Value: []byte("barval"), Expiration: secondsToExpiry}

	setTime := time.Now()
	require.NoError(t, c.Set(foo))
	require.NoError(t, c.Set(bar))

	for s := 0; s < 3; s++ {
		time.Sleep(1 * time.Second)
		require.NoError(t, c.Touch(foo.Key, secondsToExpiry), "error touching foo")
	}

	_, err := c.Get("foo")
	require.NoError(t, err, "touching failed to keep item foo alive")

	_, err = c.Get("bar")
	require.ErrorIs(t, err, ErrCacheMiss, "item bar did not expire within %v seconds", time.Since(setTime).Seconds())
}

func TestClient_releaseIdleConnections(t *testing.T) {
	const recentlyUsedThreshold = 2 * time.Second

	startServer(t, "localhost", 11221)

	getClientWithMinIdleConnsHeadroomPercentage := func(t *testing.T, headroomPercentage float64) *Client {
		c := New(net.JoinHostPort("localhost", strconv.Itoa(11221)))
		t.Cleanup(c.Close)
		c.MinIdleConnsHeadroomPercentage = headroomPercentage
		c.MaxIdleConns = 100
		c.RecentlyUsedConnsThreshold = recentlyUsedThreshold

		return c
	}

	getConn := func(c *Client) *conn {
		addr, err := c.selector.PickServer("test")
		require.NoError(t, err, "unexpected error picking server")

		connection, err := c.getConn(addr)
		require.NoError(t, err, "unexpected error getting connection")

		return connection
	}

	countFreeConns := func(c *Client) (recentlyUsed, idle int) {
		for _, stripe := range c.stripes {
			stripe.mtx.Lock()

			for _, freeConnections := range stripe.free {
				for _, freeConn := range freeConnections {
					if time.Since(freeConn.idleSince) >= c.RecentlyUsedConnsThreshold {
						idle++
					} else {
						recentlyUsed++
					}
				}
			}

			stripe.mtx.Unlock()
		}

		return
	}

	t.Run("noop if there are no free connections", func(t *testing.T) {
		c := getClientWithMinIdleConnsHeadroomPercentage(t, 50)
		c.releaseIdleConnections()

		numRecentlyUsed, numIdle := countFreeConns(c)
		require.Equal(t, 0, numRecentlyUsed)
		require.Equal(t, 0, numIdle)
	})

	t.Run("should not release recently used connections", func(t *testing.T) {
		c := getClientWithMinIdleConnsHeadroomPercentage(t, 50)

		conn1 := getConn(c)
		conn2 := getConn(c)
		conn1.release()
		conn2.release()

		c.releaseIdleConnections()

		numRecentlyUsed, numIdle := countFreeConns(c)
		require.Equal(t, 2, numRecentlyUsed)
		require.Equal(t, 0, numIdle)
	})

	t.Run("should release idle connections while honoring the configured headroom", func(t *testing.T) {
		c := getClientWithMinIdleConnsHeadroomPercentage(t, 50)

		conn1 := getConn(c)
		conn2 := getConn(c)
		conn3 := getConn(c)
		conn4 := getConn(c)

		conn1.release()
		conn2.release()
		time.Sleep(recentlyUsedThreshold)
		conn3.release()
		conn4.release()

		c.releaseIdleConnections()

		numRecentlyUsed, numIdle := countFreeConns(c)
		require.Equal(t, 2, numRecentlyUsed)
		require.Equal(t, 1, numIdle)
	})

	t.Run("should release all idle connections if headroom is zero", func(t *testing.T) {
		c := getClientWithMinIdleConnsHeadroomPercentage(t, 0)

		conn1 := getConn(c)
		conn2 := getConn(c)
		conn3 := getConn(c)
		conn4 := getConn(c)

		conn1.release()
		conn2.release()
		time.Sleep(recentlyUsedThreshold)
		conn3.release()
		conn4.release()

		c.releaseIdleConnections()

		numRecentlyUsed, numIdle := countFreeConns(c)
		require.Equal(t, 2, numRecentlyUsed)
		require.Equal(t, 0, numIdle)
	})

	t.Run("should not release idle connections if headroom is disabled (negative value)", func(t *testing.T) {
		c := getClientWithMinIdleConnsHeadroomPercentage(t, -1)

		conn1 := getConn(c)
		conn2 := getConn(c)
		conn3 := getConn(c)
		conn4 := getConn(c)

		conn1.release()
		conn2.release()
		time.Sleep(recentlyUsedThreshold)
		conn3.release()
		conn4.release()

		c.releaseIdleConnections()

		numRecentlyUsed, numIdle := countFreeConns(c)
		require.Equal(t, 2, numRecentlyUsed)
		require.Equal(t, 2, numIdle)
	})

	t.Run("should not release idle connections if headroom is 100%", func(t *testing.T) {
		c := getClientWithMinIdleConnsHeadroomPercentage(t, 100)

		conn1 := getConn(c)
		conn2 := getConn(c)
		conn3 := getConn(c)
		conn4 := getConn(c)

		conn1.release()
		conn2.release()
		time.Sleep(recentlyUsedThreshold)
		conn3.release()
		conn4.release()

		c.releaseIdleConnections()

		numRecentlyUsed, numIdle := countFreeConns(c)
		require.Equal(t, 2, numRecentlyUsed)
		require.Equal(t, 2, numIdle)
	})

	t.Run("should allow to set an headroom percentage > 100%", func(t *testing.T) {
		c := getClientWithMinIdleConnsHeadroomPercentage(t, 200)

		conn1 := getConn(c)
		conn2 := getConn(c)
		conn3 := getConn(c)
		conn4 := getConn(c)

		conn1.release()
		conn2.release()
		conn3.release()
		time.Sleep(recentlyUsedThreshold)
		conn4.release()

		c.releaseIdleConnections()

		numRecentlyUsed, numIdle := countFreeConns(c)
		require.Equal(t, 1, numRecentlyUsed)
		require.Equal(t, 2, numIdle)
	})

	t.Run("should keep all idle connections open if the computed headroom is greater than the number of available free connections", func(t *testing.T) {
		c := getClientWithMinIdleConnsHeadroomPercentage(t, 1000)

		conn1 := getConn(c)
		conn2 := getConn(c)
		conn3 := getConn(c)
		conn4 := getConn(c)

		conn1.release()
		conn2.release()
		conn3.release()
		time.Sleep(recentlyUsedThreshold)
		conn4.release()

		c.releaseIdleConnections()

		numRecentlyUsed, numIdle := countFreeConns(c)
		require.Equal(t, 1, numRecentlyUsed)
		require.Equal(t, 3, numIdle)
	})
}

func TestClient_GetMulti_ContextCancelled(t *testing.T) {
	t.Run("should respect context cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())

		c, srvw, srvReqs := getClientWithFakeServer(t)
		errCh := make(chan error)
		go func() {
			_, err := c.GetMulti(ctx, []string{"key1", "key2"})
			errCh <- err
		}()

		req := <-srvReqs
		require.Equal(t, "gets key1 key2\r\n", req)

		// Send only a header portion of the response, causing the client to block, waiting for the rest.
		_, err := io.WriteString(srvw, "VALUE key1 0 5\r\n")
		require.NoError(t, err, "write GetMulti response header")

		// Cancel context immediately to trigger cancellation during parsing
		cancel()

		// Send the rest of the response to unblock the client and to trigger the connection draining.
		_, err = io.WriteString(srvw, "abcde\r\nVALUE key2 0 3\r\nabc\r\nEND\r\n")
		require.NoError(t, err, "write GetMulti response")

		require.ErrorIs(t, <-errCh, context.Canceled)
	})

	t.Run("should respect context cancelled when connection draining fails", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())

		c, srvw, srvReqs := getClientWithFakeServer(t)
		errCh := make(chan error)
		go func() {
			_, err := c.GetMulti(ctx, []string{"key1", "key2"})
			errCh <- err
		}()

		req := <-srvReqs
		require.Equal(t, "gets key1 key2\r\n", req)

		// Send only a header portion of the response, causing the client to block, waiting for the rest.
		_, err := io.WriteString(srvw, "VALUE key1 0 5\r\n")
		require.NoError(t, err, "write GetMulti response header")

		// Cancel context immediately to trigger cancellation during parsing
		cancel()

		// This chunk of the response isn't complete, because it doesn't end with "END\r\n".
		// Draining this request will cause the connection to timeout. This shouldn't be visible to the caller, because the context was already cancelled.
		_, err = io.WriteString(srvw, "abcde\r\nVALUE key2 0 3\r\n")
		require.NoError(t, err, "write GetMulti response")

		require.ErrorIs(t, <-errCh, context.Canceled)
	})
}

func TestServerError_KeepsConnectionOpen(t *testing.T) {
	// countFreeConns returns the number of connections in the client's free pool.
	countFreeConns := func(c *Client) int {
		total := 0

		for _, stripe := range c.stripes {
			stripe.mtx.Lock()
			total += len(stripe.free[dummyAddr{}.String()])
			stripe.mtx.Unlock()
		}

		return total
	}

	// assertReusable verifies that the connection went back to the free pool and
	// that a subsequent request over the very same connection still works.
	assertReusable := func(t *testing.T, c *Client, srvw io.Writer, srvReqs <-chan string) {
		t.Helper()

		require.Equal(t, 1, countFreeConns(c), "free conns after SERVER_ERROR")

		errCh := make(chan error)
		go func() {
			_, err := c.Get("foo")
			errCh <- err
		}()

		require.Equal(t, "gets foo\r\n", <-srvReqs, "unexpected follow-up request")
		_, err := io.WriteString(srvw, "END\r\n")
		require.NoError(t, err, "write follow-up response")

		require.ErrorIs(t, <-errCh, ErrCacheMiss, "follow-up Get on reused connection")
	}

	t.Run("Set", func(t *testing.T) {
		c, srvw, srvReqs := getClientWithFakeServer(t)

		errCh := make(chan error)
		go func() {
			errCh <- c.Set(&Item{Key: "foo", Value: []byte("hello")})
		}()

		require.Equal(t, "set foo 0 0 5\r\n", <-srvReqs)
		<-srvReqs // data block
		_, err := io.WriteString(srvw, "SERVER_ERROR object too large for cache\r\n")
		require.NoError(t, err, "write response")

		err = <-errCh
		require.ErrorIs(t, err, ErrServerError)
		require.EqualError(t, err, "memcache: server error: object too large for cache")

		assertReusable(t, c, srvw, srvReqs)
	})

	t.Run("Get", func(t *testing.T) {
		c, srvw, srvReqs := getClientWithFakeServer(t)

		errCh := make(chan error)
		go func() {
			_, err := c.Get("foo")
			errCh <- err
		}()

		require.Equal(t, "gets foo\r\n", <-srvReqs)
		_, err := io.WriteString(srvw, "SERVER_ERROR out of memory writing get response\r\n")
		require.NoError(t, err, "write response")

		require.ErrorIs(t, <-errCh, ErrServerError)

		assertReusable(t, c, srvw, srvReqs)
	})

	t.Run("Delete", func(t *testing.T) {
		c, srvw, srvReqs := getClientWithFakeServer(t)

		errCh := make(chan error)
		go func() {
			errCh <- c.Delete("foo")
		}()

		require.Equal(t, "delete foo\r\n", <-srvReqs)
		_, err := io.WriteString(srvw, "SERVER_ERROR temporary failure\r\n")
		require.NoError(t, err, "write response")

		require.ErrorIs(t, <-errCh, ErrServerError)

		assertReusable(t, c, srvw, srvReqs)
	})

	t.Run("Increment", func(t *testing.T) {
		c, srvw, srvReqs := getClientWithFakeServer(t)

		errCh := make(chan error)
		go func() {
			_, err := c.Increment("foo", 1)
			errCh <- err
		}()

		require.Equal(t, "incr foo 1\r\n", <-srvReqs)
		_, err := io.WriteString(srvw, "SERVER_ERROR temporary failure\r\n")
		require.NoError(t, err, "write response")

		require.ErrorIs(t, <-errCh, ErrServerError)

		assertReusable(t, c, srvw, srvReqs)
	})

	t.Run("non-protocol errors still close the connection", func(t *testing.T) {
		c, srvw, srvReqs := getClientWithFakeServer(t)

		errCh := make(chan error)
		go func() {
			errCh <- c.Set(&Item{Key: "foo", Value: []byte("hello")})
		}()

		<-srvReqs // command line
		<-srvReqs // data block
		_, err := io.WriteString(srvw, "BOGUS RESPONSE\r\n")
		require.NoError(t, err, "write response")

		err = <-errCh
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrServerError)
		require.Equal(t, 0, countFreeConns(c), "free conns after unexpected response")
	})
}

// getClientWithFakeServer creates a new client, whose dial function is bound to an in-memory synchronous server.
func getClientWithFakeServer(t *testing.T) (*Client, io.Writer, <-chan string) {
	cliConn, srvConn := net.Pipe()
	t.Cleanup(func() {
		_ = srvConn.Close()
		_ = cliConn.Close()
	})

	c := NewFromSelector(dummySelector{})
	c.DialTimeout = func(string, string, time.Duration) (net.Conn, error) {
		return cliConn, nil
	}

	srvReqs := make(chan string)
	go func() {
		br := bufio.NewReader(srvConn)
		for {
			// ignores error for simplicity
			line, _ := br.ReadSlice('\n')
			srvReqs <- string(line)
		}
	}()

	return c, srvConn, srvReqs
}

type dummyAddr struct{}

func (t dummyAddr) Network() string { return "dummy" }

func (t dummyAddr) String() string { return "dummy" }

type dummySelector struct{}

func (d dummySelector) PickServer(string) (net.Addr, error) {
	return dummyAddr{}, nil
}

func (d dummySelector) Each(f func(net.Addr) error) error {
	return f(dummyAddr{})
}

func TestClient_Close_ShouldBeIdempotent(t *testing.T) {
	startServer(t, "localhost", 11221)

	c := New(net.JoinHostPort("localhost", strconv.Itoa(11221)))

	// Call Close twice and make sure it doesn't panic the 2nd time.
	c.Close()
	c.Close()
}

func BenchmarkGetMulti(b *testing.B) {
	startServer(b, "localhost", 11221)
	c := New(net.JoinHostPort("localhost", strconv.Itoa(11221)))
	b.Cleanup(func() {
		c.Close()
	})

	var keys []string
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("bench-%d", i)
		keys = append(keys, key)

		err := c.Set(&Item{
			Key:        key,
			Value:      []byte(strings.Repeat("bench payload", 10)),
			Flags:      0,
			Expiration: 30,
		})
		if err != nil {
			b.Fatal("Could not set item for test server: ", err)
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = c.GetMulti(context.Background(), keys)
	}
}

func BenchmarkOnItem(b *testing.B) {
	fakeServer, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		b.Fatal("Could not open fake server: ", err)
	}
	b.Cleanup(func() {
		_ = fakeServer.Close()
	})

	go func() {
		for {
			if c, err := fakeServer.Accept(); err == nil {
				go func() { _, _ = io.Copy(io.Discard, c) }()
			} else {
				return
			}
		}
	}()

	addr := fakeServer.Addr()
	c := New(addr.String())
	b.Cleanup(c.Close)

	if _, err := c.getConn(addr); err != nil {
		b.Fatal("failed to initialize connection to fake server")
	}

	item := Item{Key: "foo"}
	dummyFn := func(_ *Client, _ *bufio.ReadWriter, _ *Item) error { return nil }
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = c.onItem(&item, "", dummyFn)
	}
}

func BenchmarkPickStripe(b *testing.B) {
	c := Client{}
	c.stripes = []*freeConnectionStripe{
		{
			mtx:  sync.Mutex{},
			free: make(map[string][]*conn),
		},
		{
			mtx:  sync.Mutex{},
			free: make(map[string][]*conn),
		},
	}

	keys := []string{
		"key-something-something-something-something-something-1",
		"key-something-something-something-something-something-2",
		"key-something-something-something-something-something-3",
		"key-something-something-something-something-something-4",
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for i := range keys {
			_ = c.pickStripe(keys[i])
		}
	}
}

// Benchmark the effect of adding padding to freeConnectionStripe to make sure
// each stripe is on a different cache line (usually 64 bytes) which avoids false
// sharing.
func BenchmarkFreeConnectionStripeLayout(b *testing.B) {
	const numStripes = 16

	stripes := make([]*freeConnectionStripe, numStripes)
	for i := range numStripes {
		stripes[i] = &freeConnectionStripe{
			mtx:  sync.Mutex{},
			free: make(map[string][]*conn),
		}
	}

	var idx atomic.Int32
	b.RunParallel(func(pb *testing.PB) {
		stripe := stripes[int(idx.Add(1))%len(stripes)]
		for pb.Next() {
			// Without padding, locking the mutex of one stripe would invalidate
			// the cached value of an adjacent stripe.
			stripe.mtx.Lock()
			stripe.mtx.Unlock() //nolint:staticcheck
		}
	})
}

const benchSetNumItems = 16

func getItems(count int) []*Item {
	var out []*Item

	for i := range count {
		out = append(out, &Item{
			Key:        fmt.Sprintf("something-%d", i),
			Flags:      uint32(i + 1),
			Value:      []byte("Fuga dolores est optio eius ratione dolores. Illum quas nihil recusandae inventore iusto soluta at. Et qui numquam illum explicabo officia"),
			Expiration: 300,
		})
	}

	return out
}

func BenchmarkSetSingle(b *testing.B) {
	startServer(b, "localhost", 11211)
	startServer(b, "localhost", 11221)
	c := New(
		net.JoinHostPort("localhost", strconv.Itoa(11211)),
		net.JoinHostPort("localhost", strconv.Itoa(11221)),
	)
	b.Cleanup(func() {
		c.Close()
	})

	_ = c.Ping()
	items := getItems(benchSetNumItems)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, item := range items {
			if err := c.Set(item); err != nil {
				b.Fatalf("unexpected error: %s", err)
			}
		}
	}
}

func BenchmarkSetMulti(b *testing.B) {
	// Start two servers because the SetMulti method takes shortcuts
	// when there's only a single server. This gives us a good idea
	// of the worst case performance (channels + goroutines).
	startServer(b, "localhost", 11211)
	startServer(b, "localhost", 11221)
	c := New(
		net.JoinHostPort("localhost", strconv.Itoa(11211)),
		net.JoinHostPort("localhost", strconv.Itoa(11221)),
	)
	b.Cleanup(func() {
		c.Close()
	})

	_ = c.Ping()
	items := getItems(benchSetNumItems)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.SetMulti(items, benchSetNumItems); err != nil {
			b.Fatalf("unexpected error: %s", err)
		}
	}
}

func BenchmarkScanGetResponseLine(b *testing.B) {
	line := []byte("VALUE foobar1234 0 4096 1234\r\n")
	var it Item
	for i := 0; i < b.N; i++ {
		_, err := scanGetResponseLine(line, &it)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseGetResponse(b *testing.B) {
	valueSize := 500
	response := strings.NewReader(fmt.Sprintf("VALUE foobar1234 0 %v 1234\r\n%s\r\nEND\r\n", valueSize, strings.Repeat("a", valueSize)))

	opts := newOptions(WithAllocator(newTestAllocator(valueSize + 2)))
	reader := bufio.NewReader(response)

	startServer(b, "localhost", 11221)
	serverAddr := net.JoinHostPort("localhost", strconv.Itoa(11221))

	c := New(serverAddr)
	b.Cleanup(func() {
		c.Close()
	})

	addr, err := net.ResolveTCPAddr("tcp", serverAddr)
	if err != nil {
		b.Fatalf("failed to resolve address %q: %q", serverAddr, err)
	}

	cn, err := c.getConn(addr)
	if err != nil {
		b.Fatalf("failed to get connection: %q", err)
	}

	for i := 0; i < b.N; i++ {
		err := c.parseGetResponse(context.Background(), reader, cn, opts, func(it *Item) {
			opts.Alloc.Put(&it.Value)
		})
		if err != nil {
			b.Fatal(err)
		}
		_, err = response.Seek(0, 0)
		if err != nil {
			b.Fatal(err)
		}
		reader.Reset(response)

	}
}

type testAllocator struct {
	pool    sync.Pool
	maxSize int
	numGets int
	numPuts int
}

func newTestAllocator(maxSize int) *testAllocator {
	return &testAllocator{
		maxSize: maxSize,
		pool: sync.Pool{
			New: func() interface{} {
				b := make([]byte, maxSize)
				return &b
			},
		},
	}
}

func (p *testAllocator) Get(sz int) *[]byte {
	if sz > p.maxSize {
		panic("unexpected allocation size in test allocator")
	}

	p.numGets += 1
	bufPtr := p.pool.Get().(*[]byte)
	return bufPtr
}

func (p *testAllocator) Put(b *[]byte) {
	p.numPuts += 1
	p.pool.Put(b)
}

type mockAllocator struct {
	get func(sz int) *[]byte
	put func(b *[]byte)
}

func (m *mockAllocator) Get(sz int) *[]byte {
	return m.get(sz)
}

func (m *mockAllocator) Put(b *[]byte) {
	m.put(b)
}

func TestWithShardKey(t *testing.T) {
	ports := []int{11241, 11251, 11261}
	addrs := make([]string, len(ports))
	direct := make([]*Client, len(ports))
	for i, port := range ports {
		startServer(t, "localhost", port)
		addrs[i] = net.JoinHostPort("localhost", strconv.Itoa(port))
		direct[i] = New(addrs[i])
		t.Cleanup(direct[i].Close)
	}

	servers := &ServerList{}
	require.NoError(t, servers.SetServers(addrs...), "unable to set servers in selector")
	selector := &recordingSelector{ServerSelector: servers}
	c := NewFromSelector(selector)
	t.Cleanup(c.Close)

	ctx := context.Background()

	t.Run("GetMulti with the shard key finds the items that Set stored on one server", func(t *testing.T) {
		keys := storeItems(t, c, servers, "found", 20, "object-a")

		got, err := c.GetMulti(ctx, keys, WithShardKey("object-a"))
		require.NoError(t, err)
		require.Len(t, got, len(keys))
		for _, key := range keys {
			require.Equal(t, key, string(got[key].Value), "value for key %q", key)
		}

		holders := 0
		for i, d := range direct {
			onServer, err := d.GetMulti(ctx, keys)
			require.NoError(t, err, "GetMulti on server %d", i)
			switch len(onServer) {
			case len(keys):
				holders++
			case 0:
			default:
				require.Failf(t, "server holds some of the items", "server %d holds %d of %d items, want all or none", i, len(onServer), len(keys))
			}
		}
		require.Equal(t, 1, holders, "number of servers that hold the items")
	})

	t.Run("GetMulti without the shard key misses the items that Set stored with one", func(t *testing.T) {
		keys := storeItems(t, c, servers, "missed", 20, "object-b")

		got, err := c.GetMulti(ctx, keys)
		require.NoError(t, err)
		require.Less(t, len(got), len(keys), "GetMulti found all the items without the shard key")
	})

	t.Run("GetMulti with the shard key asks the selector once, with the shard key", func(t *testing.T) {
		keys := storeItems(t, c, servers, "once", 5, "object-c")
		selector.reset()

		_, err := c.GetMulti(ctx, keys, WithShardKey("object-c"))
		require.NoError(t, err)
		require.Equal(t, []string{"object-c"}, selector.pickedKeys(), "the selector should pick only the shard key")
	})

	t.Run("GetMulti without the shard key asks the selector for each key", func(t *testing.T) {
		keys := storeItems(t, c, servers, "each", 5, "")
		selector.reset()

		_, err := c.GetMulti(ctx, keys)
		require.NoError(t, err)
		require.ElementsMatch(t, keys, selector.pickedKeys())
	})

	t.Run("GetMulti with the shard key and no keys asks no server", func(t *testing.T) {
		selector.reset()

		got, err := c.GetMulti(ctx, nil, WithShardKey("object-d"))
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Empty(t, got)
		require.Empty(t, selector.pickedKeys(), "the selector should pick nothing")
	})

	t.Run("GetMulti with the shard key returns ErrMalformedKey for an illegal key", func(t *testing.T) {
		selector.reset()

		_, err := c.GetMulti(ctx, []string{"legal", "not legal"}, WithShardKey("object-e"))
		require.ErrorIs(t, err, ErrMalformedKey)
		require.Empty(t, selector.pickedKeys(), "the selector should pick nothing")
	})

	t.Run("Get finds an item that Set stored with the shard key", func(t *testing.T) {
		key := "get-key"
		shardKey := stringOnOtherServer(t, servers, key)
		require.NoError(t, c.Set(&Item{Key: key, Value: []byte("v")}, WithShardKey(shardKey)))

		item, err := c.Get(key, WithShardKey(shardKey))
		require.NoError(t, err)
		require.Equal(t, "v", string(item.Value))

		_, err = c.Get(key)
		require.ErrorIs(t, err, ErrCacheMiss, "Get without the shard key")
	})

	t.Run("Get finds an item that Set stored with the per-item shard key", func(t *testing.T) {
		key := "get-key-per-item"
		shardKey := stringOnOtherServer(t, servers, key)
		require.NoError(t, c.Set(&Item{Key: key, ShardKey: shardKey, Value: []byte("v")}))

		item, err := c.Get(key, WithShardKey(shardKey))
		require.NoError(t, err)
		require.Equal(t, "v", string(item.Value))

		_, err = c.Get(key)
		require.ErrorIs(t, err, ErrCacheMiss, "Get without the shard key")
	})

	t.Run("Add and Replace use the server of the shard key", func(t *testing.T) {
		key := "add-replace-key"
		shardKey := stringOnOtherServer(t, servers, key)
		withShardKey := WithShardKey(shardKey)

		require.ErrorIs(t, c.Replace(&Item{Key: key, Value: []byte("1")}, withShardKey), ErrNotStored, "Replace of a missing item")
		require.NoError(t, c.Add(&Item{Key: key, Value: []byte("1")}, withShardKey))
		require.ErrorIs(t, c.Add(&Item{Key: key, Value: []byte("2")}, withShardKey), ErrNotStored, "Add of an existing item")
		require.NoError(t, c.Replace(&Item{Key: key, Value: []byte("3")}, withShardKey))

		item, err := c.Get(key, withShardKey)
		require.NoError(t, err)
		require.Equal(t, "3", string(item.Value))
	})

	t.Run("Add and Replace use the server of the per-item shard key", func(t *testing.T) {
		key := "add-replace-key-per-item"
		shardKey := stringOnOtherServer(t, servers, key)
		withShardKey := WithShardKey(shardKey)

		require.ErrorIs(t, c.Replace(&Item{Key: key, ShardKey: shardKey, Value: []byte("1")}), ErrNotStored, "Replace of a missing item")
		require.NoError(t, c.Add(&Item{Key: key, ShardKey: shardKey, Value: []byte("1")}))
		require.ErrorIs(t, c.Add(&Item{Key: key, Value: []byte("2")}, withShardKey), ErrNotStored, "Add of an existing item")
		require.NoError(t, c.Replace(&Item{Key: key, Value: []byte("3")}, withShardKey))

		item, err := c.Get(key, withShardKey)
		require.NoError(t, err)
		require.Equal(t, "3", string(item.Value))
	})

	t.Run("CompareAndSwap swaps an item that sits on the server of the shard key", func(t *testing.T) {
		key := "cas-key"
		shardKey := stringOnOtherServer(t, servers, key)
		withShardKey := WithShardKey(shardKey)
		require.NoError(t, c.Set(&Item{Key: key, Value: []byte("old")}, withShardKey))

		item, err := c.Get(key, withShardKey)
		require.NoError(t, err)
		item.Value = []byte("new")
		require.NoError(t, c.CompareAndSwap(item, withShardKey))

		item, err = c.Get(key, withShardKey)
		require.NoError(t, err)
		require.Equal(t, "new", string(item.Value))
	})

	t.Run("CompareAndSwap swaps an item that sits on the server of the per-item shard key", func(t *testing.T) {
		key := "cas-key-per-item"
		shardKey := stringOnOtherServer(t, servers, key)
		withShardKey := WithShardKey(shardKey)
		require.NoError(t, c.Set(&Item{Key: key, Value: []byte("old")}, withShardKey))

		item, err := c.Get(key, withShardKey)
		require.NoError(t, err)
		item.Value = []byte("new")
		item.ShardKey = shardKey
		require.NoError(t, c.CompareAndSwap(item))

		item, err = c.Get(key, withShardKey)
		require.NoError(t, err)
		require.Equal(t, "new", string(item.Value))
	})

	t.Run("Touch, Increment, Decrement and Delete act on an item that sits on the server of the shard key", func(t *testing.T) {
		key := "counter-key"
		shardKey := stringOnOtherServer(t, servers, key)
		withShardKey := WithShardKey(shardKey)
		require.NoError(t, c.Set(&Item{Key: key, Value: []byte("10")}, withShardKey))

		require.NoError(t, c.Touch(key, 100, withShardKey))

		got, err := c.Increment(key, 5, withShardKey)
		require.NoError(t, err)
		require.Equal(t, uint64(15), got)

		got, err = c.Decrement(key, 3, withShardKey)
		require.NoError(t, err)
		require.Equal(t, uint64(12), got)

		require.NoError(t, c.Delete(key, withShardKey))
		_, err = c.Get(key, withShardKey)
		require.ErrorIs(t, err, ErrCacheMiss, "Get after Delete")
	})

	t.Run("SetMulti acts on an item that sits on the server of the shard key", func(t *testing.T) {
		key := "setmulti-key"
		shardKey := stringOnOtherServer(t, servers, key)
		withShardKey := WithShardKey(shardKey)
		_, err := c.SetMulti([]*Item{{Key: key, Expiration: 300, Value: []byte("10")}}, 1, withShardKey)
		require.NoError(t, err)

		_, err = c.Get(key, withShardKey)
		require.NoError(t, err)
	})

	t.Run("SetMulti acts on an item that sits on the server of the per-item shard key", func(t *testing.T) {
		key := "setmulti-key-per-item"
		shardKey := stringOnOtherServer(t, servers, key)
		_, err := c.SetMulti([]*Item{{Key: key, ShardKey: shardKey, Expiration: 300, Value: []byte("10")}}, 1)
		require.NoError(t, err)

		_, err = c.Get(key, WithShardKey(shardKey))
		require.NoError(t, err)
	})

	t.Run("SetMulti acts on items that set on multiple servers by per-item shard key", func(t *testing.T) {
		shardKeyA := "setmulti-shard-key-per-item-a"
		shardKeyB := stringOnOtherServer(t, servers, shardKeyA)
		items := []*Item{
			{Key: "set-multi-key-per-item-a-1", ShardKey: shardKeyA, Expiration: 180, Value: []byte("1")},
			{Key: "set-multi-key-per-item-a-2", ShardKey: shardKeyA, Expiration: 180, Value: []byte("2")},
			{Key: "set-multi-key-per-item-b-1", ShardKey: shardKeyB, Expiration: 180, Value: []byte("3")},
			{Key: "set-multi-key-per-item-b-2", ShardKey: shardKeyB, Expiration: 180, Value: []byte("4")},
		}
		res, err := c.SetMulti(items, 2)
		require.NoError(t, err)
		require.Equal(t, len(items), res.Stored, "SetMulti results: %+v", res)

		for _, item := range items {
			got, err := c.Get(item.Key, WithShardKey(item.ShardKey))
			require.NoError(t, err, "Get %q", item.Key)
			require.Equal(t, item.Value, got.Value, "value for key %q", item.Key)
		}
	})

	t.Run("SetMulti returns an error for conflicting option and per-item shard keys", func(t *testing.T) {
		_, err := c.SetMulti([]*Item{{Key: "key-1", ShardKey: "shard-key-1", Expiration: 30, Value: []byte("1")}}, 1, WithShardKey("shard-key-2"))
		require.ErrorIs(t, err, ErrMalformedKey)
	})

	t.Run("GetMulti with the shard key returns the items that arrived before a server error", func(t *testing.T) {
		type result struct {
			items map[string]*Item
			err   error
		}
		fakeClient, srvw, srvReqs := getClientWithFakeServer(t)
		fakeClient.Timeout = time.Second
		resCh := make(chan result, 1)
		go func() {
			items, err := fakeClient.GetMulti(ctx, []string{"key1", "key2"}, WithShardKey("object-g"))
			resCh <- result{items, err}
		}()

		select {
		case req := <-srvReqs:
			require.Equal(t, "gets key1 key2\r\n", req, "GetMulti should send one gets command with the item keys only")
		case res := <-resCh:
			require.Failf(t, "GetMulti returned before it sent a request", "err: %v", res.err)
		case <-time.After(5 * time.Second):
			require.Fail(t, "GetMulti sent no request")
		}
		_, err := io.WriteString(srvw, "VALUE key1 0 5 1\r\nhello\r\nSERVER_ERROR out of memory\r\n")
		require.NoError(t, err, "write the server response")

		select {
		case res := <-resCh:
			require.ErrorIs(t, res.err, ErrServerError)
			require.Contains(t, res.items, "key1", "GetMulti should return the item that arrived before the error")
			require.Equal(t, "hello", string(res.items["key1"].Value))
		case <-time.After(5 * time.Second):
			require.Fail(t, "GetMulti did not return")
		}
	})

	t.Run("GetMulti with the shard key returns ErrNoServers when the selector has no server", func(t *testing.T) {
		noServers := NewFromSelector(&ServerList{})
		t.Cleanup(noServers.Close)

		_, err := noServers.GetMulti(ctx, []string{"key"}, WithShardKey("object-h"))
		require.ErrorIs(t, err, ErrNoServers)
	})

	t.Run("GetMulti returns the items of a live server together with the error of a dead server", func(t *testing.T) {
		mixed := &ServerList{}
		require.NoError(t, mixed.SetServers(addrs[0], closedAddr(t)), "unable to set servers in selector")
		mixedClient := NewFromSelector(mixed)
		t.Cleanup(mixedClient.Close)

		var keys []string
		require.NoError(t, mixed.Each(func(addr net.Addr) error {
			keys = append(keys, keyOnServer(t, mixed, addr, "mixed"))
			return nil
		}))
		require.NoError(t, direct[0].Set(&Item{Key: keys[0], Value: []byte("live")}))

		got, err := mixedClient.GetMulti(ctx, keys)
		require.Error(t, err, "want the error of the dead server")
		require.Contains(t, got, keys[0], "want the item of the live server")
		require.Equal(t, "live", string(got[keys[0]].Value))
	})

	t.Run("GetMulti finds the items with the shard key and the allocator in either option order", func(t *testing.T) {
		keys := storeItems(t, c, servers, "alloc", 5, "object-i")
		alloc := newTestAllocator(1024)

		for _, opts := range [][]Option{
			{WithAllocator(alloc), WithShardKey("object-i")},
			{WithShardKey("object-i"), WithAllocator(alloc)},
		} {
			getsBefore := alloc.numGets
			got, err := c.GetMulti(ctx, keys, opts...)
			require.NoError(t, err)
			require.Len(t, got, len(keys))
			require.Greater(t, alloc.numGets, getsBefore, "GetMulti did not use the allocator")
		}
	})

	t.Run("an empty shard key picks the server of the item key", func(t *testing.T) {
		key := stringOnOtherServer(t, servers, "")
		keyAddr, err := servers.PickServer(key)
		require.NoError(t, err)
		wantServer := serverIndex(t, servers, keyAddr)
		require.NoError(t, c.Set(&Item{Key: key, Value: []byte("v")}, WithShardKey("")))

		for i, d := range direct {
			_, err := d.Get(key)
			require.Equal(t, i == wantServer, err == nil, "server %d holds the item", i)
		}

		_, err = c.Get(key, WithShardKey(""))
		require.NoError(t, err)
	})

	t.Run("Set, Get and GetMulti accept a shard key of 250 bytes", func(t *testing.T) {
		key := "longest-shard-key-item"
		withShardKey := WithShardKey(strings.Repeat("x", 250))

		require.NoError(t, c.Set(&Item{Key: key, Value: []byte("v")}, withShardKey))

		_, err := c.Get(key, withShardKey)
		require.NoError(t, err)

		got, err := c.GetMulti(ctx, []string{key}, withShardKey)
		require.NoError(t, err)
		require.Len(t, got, 1)
	})

	t.Run("every method returns ErrMalformedKey and picks no server for an illegal shard key", func(t *testing.T) {
		illegalShardKeys := map[string]string{
			"a space":             "not legal",
			"a control character": "not\x01legal",
			"a line break":        "not\r\nlegal",
			"251 bytes":           strings.Repeat("x", 251),
		}

		for name, shardKey := range illegalShardKeys {
			t.Run("shard key with "+name, func(t *testing.T) {
				recorder := &recordingSelector{ServerSelector: servers}
				rc := NewFromSelector(recorder)
				t.Cleanup(rc.Close)

				withShardKey := WithShardKey(shardKey)
				newItem := func() *Item { return &Item{Key: "legal-item-key", Value: []byte("v")} }
				calls := map[string]func() error{
					"Get": func() error {
						_, err := rc.Get("legal-item-key", withShardKey)
						return err
					},
					"GetMulti": func() error {
						_, err := rc.GetMulti(ctx, []string{"legal-item-key"}, withShardKey)
						return err
					},
					"GetMulti with no item keys": func() error {
						_, err := rc.GetMulti(ctx, nil, withShardKey)
						return err
					},
					"Set": func() error { return rc.Set(newItem(), withShardKey) },
					"SetMulti": func() error {
						_, err := rc.SetMulti([]*Item{newItem()}, 1, withShardKey)
						return err
					},
					"Add":            func() error { return rc.Add(newItem(), withShardKey) },
					"Replace":        func() error { return rc.Replace(newItem(), withShardKey) },
					"CompareAndSwap": func() error { return rc.CompareAndSwap(newItem(), withShardKey) },
					"Touch":          func() error { return rc.Touch("legal-item-key", 100, withShardKey) },
					"Delete":         func() error { return rc.Delete("legal-item-key", withShardKey) },
					"Increment": func() error {
						_, err := rc.Increment("legal-item-key", 1, withShardKey)
						return err
					},
					"Decrement": func() error {
						_, err := rc.Decrement("legal-item-key", 1, withShardKey)
						return err
					},
				}

				for method, call := range calls {
					assert.ErrorIs(t, call(), ErrMalformedKey, "method %s", method)
				}
				assert.Empty(t, recorder.pickedKeys(), "the selector should pick nothing")
			})
		}
	})

	t.Run("the last shard key option of a call wins", func(t *testing.T) {
		key := "last-wins-key"
		shardKey := stringOnOtherServer(t, servers, key)
		firstShardKey := stringOnOtherServer(t, servers, shardKey)

		item := &Item{Key: key, Value: []byte("v")}
		require.NoError(t, c.Set(item, WithShardKey(firstShardKey), WithShardKey(shardKey)))

		_, err := c.Get(key, WithShardKey(shardKey))
		require.NoError(t, err)
	})

	t.Run("every method returns ErrMalformedKey and opens no connection for an illegal item key with a legal shard key", func(t *testing.T) {
		var dials atomic.Int32
		rc := NewFromSelector(servers)
		rc.DialTimeout = func(network, address string, timeout time.Duration) (net.Conn, error) {
			dials.Add(1)
			return net.DialTimeout(network, address, timeout)
		}
		t.Cleanup(rc.Close)

		illegal := "not legal"
		withShardKey := WithShardKey("object-j")
		newItem := func() *Item { return &Item{Key: illegal, Value: []byte("v")} }
		calls := map[string]func() error{
			"Get": func() error {
				_, err := rc.Get(illegal, withShardKey)
				return err
			},
			"Set": func() error { return rc.Set(newItem(), withShardKey) },
			"SetMulti": func() error {
				_, err := rc.SetMulti([]*Item{newItem()}, 1, withShardKey)
				return err
			},
			"Add":            func() error { return rc.Add(newItem(), withShardKey) },
			"Replace":        func() error { return rc.Replace(newItem(), withShardKey) },
			"CompareAndSwap": func() error { return rc.CompareAndSwap(newItem(), withShardKey) },
			"Touch":          func() error { return rc.Touch(illegal, 100, withShardKey) },
			"Delete":         func() error { return rc.Delete(illegal, withShardKey) },
			"Increment": func() error {
				_, err := rc.Increment(illegal, 1, withShardKey)
				return err
			},
			"Decrement": func() error {
				_, err := rc.Decrement(illegal, 1, withShardKey)
				return err
			},
		}

		for name, call := range calls {
			assert.ErrorIs(t, call(), ErrMalformedKey, "method %s", name)
		}
		assert.Zero(t, dials.Load(), "the client should open no connections")
	})
}

type recordingSelector struct {
	ServerSelector

	mu     sync.Mutex
	picked []string
}

func (s *recordingSelector) PickServer(key string) (net.Addr, error) {
	s.mu.Lock()
	s.picked = append(s.picked, key)
	s.mu.Unlock()
	return s.ServerSelector.PickServer(key)
}

func (s *recordingSelector) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.picked = nil
}

func (s *recordingSelector) pickedKeys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.picked)
}

// storeItems stores n items with shardKey, if it is not empty, and returns
// their keys. The key of item i is prefix-i, and its value is its key. It fails
// the test when the keys all hash to one server, because GetMulti without the
// shard key then reaches one server and the test proves nothing.
func storeItems(t *testing.T, c *Client, servers *ServerList, prefix string, n int, shardKey string) []string {
	t.Helper()

	var opts []Option
	if shardKey != "" {
		opts = append(opts, WithShardKey(shardKey))
	}

	keys := make([]string, n)
	owners := map[string]struct{}{}
	for i := range keys {
		keys[i] = fmt.Sprintf("%s-%d", prefix, i)
		addr, err := servers.PickServer(keys[i])
		require.NoError(t, err)
		owners[addr.String()] = struct{}{}
		require.NoError(t, c.Set(&Item{Key: keys[i], Value: []byte(keys[i])}, opts...), "Set %q", keys[i])
	}
	require.GreaterOrEqual(t, len(owners), 2, "the keys with prefix %q should hash to at least two servers", prefix)
	return keys
}

// stringOnOtherServer returns a string that picks a different server than ref.
func stringOnOtherServer(t *testing.T, servers *ServerList, ref string) string {
	t.Helper()

	refAddr, err := servers.PickServer(ref)
	require.NoError(t, err)
	for i := 0; i < 1000; i++ {
		candidate := fmt.Sprintf("%s-shard-%d", ref, i)
		addr, err := servers.PickServer(candidate)
		require.NoError(t, err)
		if addr.String() != refAddr.String() {
			return candidate
		}
	}
	require.Failf(t, "no string picks another server", "no string picks a server other than the one of %q", ref)
	return ""
}

// keyOnServer returns a key with prefix that picks the server at addr.
func keyOnServer(t *testing.T, servers *ServerList, addr net.Addr, prefix string) string {
	t.Helper()

	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("%s-%d", prefix, i)
		picked, err := servers.PickServer(key)
		require.NoError(t, err)
		if picked.String() == addr.String() {
			return key
		}
	}
	require.Failf(t, "no key picks the server", "no key picks the server %s", addr)
	return ""
}

// serverIndex returns the position of addr in the server list.
func serverIndex(t *testing.T, servers *ServerList, addr net.Addr) int {
	t.Helper()

	index, found := 0, -1
	_ = servers.Each(func(a net.Addr) error {
		if a.String() == addr.String() {
			found = index
		}
		index++
		return nil
	})
	require.GreaterOrEqual(t, found, 0, "the server %s is not in the list", addr)
	return found
}

// closedAddr returns the address of a port where nothing listens.
func closedAddr(t *testing.T) string {
	t.Helper()

	l, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}
