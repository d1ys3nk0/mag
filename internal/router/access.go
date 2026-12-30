package router

import (
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/proxy"
)

type keyIdentity struct{}

// KeyID returns the admitted client key identity for this request.
func KeyID(ctx context.Context) string {
	return AuthenticatedKey(ctx).ID
}

// AuthenticatedKey returns the grant associated with this request by AdmitKey.
func AuthenticatedKey(ctx context.Context) clientkey.Key {
	key, _ := ctx.Value(keyIdentity{}).(clientkey.Key)
	return key
}

func groupPath(path string) (group, normalized string, ok bool) {
	group, suffix, found := strings.Cut(strings.TrimPrefix(path, "/"), "/")
	if !found || group == "" || !strings.HasPrefix(suffix, "v1/") {
		return "", "", false
	}
	return group, "/" + suffix, true
}

// NativeService resolves the first two path components against the group's
// configured service catalog without consulting caller-supplied headers.
func (r *Router) NativeService(path string) (group, name, suffix string, ok bool) {
	group, rest, found := strings.Cut(strings.TrimPrefix(path, "/"), "/")
	if !found {
		return "", "", "", false
	}
	name, suffix, _ = strings.Cut(rest, "/")
	_, configured := r.cfg.Groups[group].Services[name]
	return group, name, "/" + suffix, name != "v1" && configured
}

func AllowsService(ctx context.Context, name string) bool {
	key := AuthenticatedKey(ctx)
	return key.ID != "" && (key.Services == nil || slices.Contains(key.Services, name))
}

// RequireKey checks the URL group and current grant before invoking the proxy.
func (r *Router) RequireKey(keys clientkey.Registry, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if admitted, _ := r.AdmitKey(keys, w, req); admitted != nil {
			next.ServeHTTP(w, admitted)
		}
	})
}

// AdmitKey returns the authorized request and its key ID, or writes a denial.
func (r *Router) AdmitKey(keys clientkey.Registry, w http.ResponseWriter, req *http.Request) (*http.Request, string) {
	group, _, ok := groupPath(req.URL.Path)
	if !ok {
		group, _, _, ok = r.NativeService(req.URL.Path)
	}
	if _, configured := r.cfg.Groups[group]; !ok || !configured {
		http.NotFound(w, req)
		return nil, ""
	}
	auth := req.Header.Values("Authorization")
	if len(auth) == 1 {
		scheme, token, found := strings.Cut(auth[0], " ")
		if found && strings.EqualFold(scheme, "Bearer") {
			if key, err := keys.Authenticate(token, group); err == nil && key.ID != "" {
				ctx := context.WithValue(req.Context(), keyIdentity{}, key)
				admitted := proxy.WithModelGrant(req.WithContext(ctx), key.Models)
				if strings.EqualFold(req.Header.Get("Upgrade"), "websocket") {
					admitted = proxy.WithWebSocketAuthorization(admitted, func(kind, model string) bool {
						current, err := keys.Authenticate(token, group)
						return err == nil && current.ID == key.ID &&
							(current.Models == nil || kind == "response.cancel" || (kind == "response.create" && slices.Contains(current.Models, model)))
					})
				}
				return admitted, key.ID
			}
		}
	}
	w.Header().Set("WWW-Authenticate", "Bearer")
	http.Error(w, "mag: unauthorized", http.StatusUnauthorized)
	return nil, ""
}
