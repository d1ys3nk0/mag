package router

import (
	"context"
	"net/http"
	"strings"

	"github.com/d1ys3nk0/mag/internal/clientkey"
)

type keyIdentity struct{}

// KeyID returns the admitted client key identity for this request.
func KeyID(ctx context.Context) string {
	id, _ := ctx.Value(keyIdentity{}).(string)
	return id
}

func groupPath(path string) (group, normalized string, ok bool) {
	group, suffix, found := strings.Cut(strings.TrimPrefix(path, "/"), "/")
	if !found || group == "" || !strings.HasPrefix(suffix, "v1/") {
		return "", "", false
	}
	return group, "/" + suffix, true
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
	if _, configured := r.cfg.Groups[group]; !ok || !configured {
		http.NotFound(w, req)
		return nil, ""
	}
	auth := req.Header.Values("Authorization")
	if len(auth) == 1 {
		scheme, token, found := strings.Cut(auth[0], " ")
		if found && strings.EqualFold(scheme, "Bearer") {
			if id, err := keys.Authorize(token, group); err == nil && id != "" {
				ctx := context.WithValue(req.Context(), keyIdentity{}, id)
				return req.WithContext(ctx), id
			}
		}
	}
	w.Header().Set("WWW-Authenticate", "Bearer")
	http.Error(w, "mag: unauthorized", http.StatusUnauthorized)
	return nil, ""
}
