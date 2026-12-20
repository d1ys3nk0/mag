package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/d1ys3nk0/stp/internal/provider"
	"github.com/d1ys3nk0/stp/internal/proxy"
)

type serverOptions struct {
	host       string
	port       int
	requireKey bool
	key        string
}

func (o *serverOptions) validate() error {
	if o.host == "" || o.port < 1 || o.port > 65535 {
		return errors.New("specify a host and a port between 1 and 65535")
	}
	if o.requireKey {
		o.key = os.Getenv("STP_API_KEY")
		if o.key == "" || strings.ContainsAny(o.key, " \t\r\n") {
			return errors.New("set STP_API_KEY to a nonempty bearer token without whitespace")
		}
	}
	return nil
}

func serve(ctx context.Context, client provider.Client, opts serverOptions, diagnostics io.Writer) error {
	if _, err := client.Status(ctx); err != nil {
		return fmt.Errorf("cannot validate subscription: %w", err)
	}
	listener, err := net.Listen("tcp", net.JoinHostPort(opts.host, strconv.Itoa(opts.port)))
	if err != nil {
		return err
	}
	defer listener.Close()
	if !listener.Addr().(*net.TCPAddr).IP.IsLoopback() && !opts.requireKey {
		fmt.Fprintln(diagnostics, "WARNING: anyone who can reach this listener can use your subscription. Enable --require-api-key to restrict access.")
	}
	server := &http.Server{
		Handler:           proxy.New(client, opts.key),
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          log.New(io.Discard, "", 0),
	}
	fmt.Fprintf(diagnostics, "Listening at http://%s/v1\n", listener.Addr())
	stopped := make(chan error, 1)
	go func() { stopped <- server.Serve(listener) }()
	select {
	case err := <-stopped:
		return err
	case <-ctx.Done():
		// Allow an in-flight OAuth exchange (bounded at 45 seconds) to
		// persist rotated credentials before releasing the profile lock.
		shutdown, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			return server.Close()
		}
		return nil
	}
}
