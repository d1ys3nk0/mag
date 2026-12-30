package router

import (
	"context"
	"net/http"
	"strings"

	"github.com/d1ys3nk0/mag/internal/clientkey"
	"github.com/d1ys3nk0/mag/internal/proxy"
	"github.com/d1ys3nk0/mag/internal/usage"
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
	return key.ID != "" && key.EffectivePermissions().Services.Allows(name)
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
	var service string
	if !ok {
		group, service, _, ok = r.NativeService(req.URL.Path)
	}
	if _, configured := r.cfg.Groups[group]; !ok || !configured {
		http.NotFound(w, req)
		return nil, ""
	}
	auth := req.Header.Values("Authorization")
	if len(auth) == 1 {
		scheme, token, found := strings.Cut(auth[0], " ")
		if found && strings.EqualFold(scheme, "Bearer") {
			key, err := keys.AuthenticateCredential(token)
			if err != nil {
				http.Error(w, "mag: key registry unavailable", http.StatusServiceUnavailable)
				return nil, ""
			}
			if key.ID != "" {
				subject := usage.Subject{UserID: key.UserID(), KeyID: key.ID, BudgetID: key.BudgetID()}
				effective := key.EffectivePermissions()
				if effective.Groups.Allows(group) {
					ctx := context.WithValue(req.Context(), keyIdentity{}, key)
					admitted := req.WithContext(proxy.WithUsageSubject(ctx, subject))
					if effective.Models.Restricted() {
						admitted = proxy.WithModelPolicy(admitted, effective.Models)
					}
					if strings.EqualFold(req.Header.Get("Upgrade"), "websocket") {
						admitted = proxy.WithWebSocketAuthorization(admitted, func(kind, model string) bool {
							current, err := keys.Authenticate(token, group)
							filter := current.EffectivePermissions().Models
							return err == nil && current.ID == key.ID && (!filter.Restricted() ||
								kind == "response.cancel" || (kind == "response.create" && model != "" && filter.Allows(model)))
						})
					}
					return admitted, key.ID
				}
				if r.authorizationDenied != nil {
					r.authorizationDenied(req.Context(), subject, "", service)
				}
			}
		}
	}
	w.Header().Set("WWW-Authenticate", "Bearer")
	http.Error(w, "mag: unauthorized", http.StatusUnauthorized)
	return nil, ""
}

// SetAuthorizationDenied installs the callback for attributable group denials.
// Set it before serving requests.
func (r *Router) SetAuthorizationDenied(record func(context.Context, usage.Subject, string, string)) {
	r.authorizationDenied = record
}
