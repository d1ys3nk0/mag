package proxy

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type upgradeFixtureSource struct{ target *url.URL }

func (s upgradeFixtureSource) Target(string, string) (*url.URL, int) { return s.target, 0 }
func (s upgradeFixtureSource) Authorization(context.Context) (http.Header, uint64, error) {
	return http.Header{"Authorization": {"Bearer synthetic"}}, 0, nil
}
func (s upgradeFixtureSource) Invalidate(uint64) {}

type heldCloseConn struct {
	net.Conn
	once             sync.Once
	entered, release chan struct{}
}

func (c *heldCloseConn) Close() error {
	c.once.Do(func() { close(c.entered) })
	<-c.release
	return c.Conn.Close()
}

func TestUnrestrictedUpgradeWaitsForUpstreamClose(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		_, _, _ = c.ReadMessage()
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	proxy := New(upgradeFixtureSource{target}, "").(*handler)
	dial := proxy.transport.DialContext
	entered, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	proxy.transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &heldCloseConn{Conn: c, entered: entered, release: release}, nil
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(returned)
		proxy.ServeHTTP(w, r)
	}))
	defer server.Close()
	defer unblock()
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = client.Close()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("proxy did not start closing upstream")
	}
	select {
	case <-returned:
		t.Fatal("handler finished while upstream Close was held")
	case <-time.After(100 * time.Millisecond):
	}
	unblock()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("proxy did not return after upstream closed")
	}
}
