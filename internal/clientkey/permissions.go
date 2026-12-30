package clientkey

import "slices"

type Filter struct {
	Only []string `json:"only"`
	Deny []string `json:"deny,omitempty"`
}

func (f Filter) Allows(value string) bool {
	return (f.Only == nil || slices.Contains(f.Only, value)) && !slices.Contains(f.Deny, value)
}

func (f Filter) Restricted() bool { return f.Only != nil || len(f.Deny) > 0 }

func (f Filter) valid() bool {
	return (f.Only == nil || len(f.Deny) == 0) && validScopes(f.Only) && validScopes(f.Deny)
}

func (f Filter) Intersect(other Filter) Filter {
	if f.Only != nil {
		return Filter{Only: slices.DeleteFunc(slices.Clone(f.Only), func(value string) bool { return !other.Allows(value) })}
	}
	if other.Only != nil {
		return other.Intersect(f)
	}
	return Filter{Deny: sortedUnion(f.Deny, other.Deny)}
}

func sortedUnion(a, b []string) []string {
	result := append(slices.Clone(a), b...)
	slices.Sort(result)
	return slices.Compact(result)
}

// legacyUnion unions legacy rules, which are either allowlists or unrestricted.
func (f Filter) legacyUnion(other Filter) Filter {
	if f.Only == nil || other.Only == nil {
		return Filter{}
	}
	return Filter{Only: sortedUnion(f.Only, other.Only)}
}

type Permissions struct {
	Groups   Filter `json:"groups"`
	Models   Filter `json:"models"`
	Services Filter `json:"services"`
}

func (p Permissions) valid() bool {
	return p.Groups.valid() && p.Models.valid() && p.Services.valid()
}

func (p Permissions) Intersect(other Permissions) Permissions {
	return Permissions{p.Groups.Intersect(other.Groups), p.Models.Intersect(other.Models), p.Services.Intersect(other.Services)}
}

func (p Permissions) legacyUnion(other Permissions) Permissions {
	return Permissions{p.Groups.legacyUnion(other.Groups), p.Models.legacyUnion(other.Models), p.Services.legacyUnion(other.Services)}
}
