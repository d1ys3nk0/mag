// Package buildinfo reports release metadata or local Go build information.
package buildinfo

import "runtime/debug"

var Version = "dev"
var Commit = "unknown"

func String() string {
	version, revision := Version, Commit
	if info, ok := debug.ReadBuildInfo(); ok {
		if version == "dev" && info.Main.Version != "" && info.Main.Version != "(devel)" {
			version = info.Main.Version
		}
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" && revision == "unknown" {
				revision = setting.Value
			}
		}
	}
	return "stp " + version + " (" + revision + ")"
}
