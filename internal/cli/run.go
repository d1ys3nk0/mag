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

	"github.com/d1ys3nk0/stp/internal/config"
	"github.com/d1ys3nk0/stp/internal/proxy"
	"github.com/d1ys3nk0/stp/internal/router"
	"github.com/d1ys3nk0/stp/internal/subscription"
)

func runServer(ctx context.Context, m *subscription.Manager, cfg *config.Config, diagnostics io.Writer) error {
	key := ""
	if cfg.Server.Auth.Enabled {
		key = os.Getenv(cfg.Server.Auth.APIKeyEnv)
		if key == "" || strings.ContainsAny(key, " \t\r\n") {
			return fmt.Errorf("set %s to a nonempty bearer token without whitespace", cfg.Server.Auth.APIKeyEnv)
		}
	}
	reg, err := m.Start(ctx, cfg)
	if err != nil {
		return err
	}
	defer reg.Close()
	listener, err := net.Listen("tcp", net.JoinHostPort(cfg.Server.Host, strconv.Itoa(cfg.Server.Port)))
	if err != nil {
		return err
	}
	defer listener.Close()
	if !listener.Addr().(*net.TCPAddr).IP.IsLoopback() && key == "" {
		fmt.Fprintln(diagnostics, "WARNING: anyone who can reach this listener can use your subscriptions. Enable server authentication to restrict access.")
	}
	server := &http.Server{Handler: proxy.NewRouter(router.New(cfg, reg).Resolve, key), BaseContext: func(net.Listener) context.Context { return ctx }, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute, ErrorLog: log.New(io.Discard, "", 0)}
	fmt.Fprintf(diagnostics, "Listening at http://%s/v1\n", listener.Addr())
	stopped := make(chan error, 1)
	go func() { stopped <- server.Serve(listener) }()
	select {
	case err := <-stopped:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			return server.Close()
		}
		return nil
	}
}
