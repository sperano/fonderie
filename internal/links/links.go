// Package links builds a build's links into Lucarne (the run's log, by
// Task UID) and Sillage (the run's history, by Task name).
package links

import (
	"net/url"

	"github.com/sperano/fonderie/internal/store"
)

// sillageParam is the query parameter of Sillage's /open page: a link or
// a Kelos reference it resolves to the run's story.
const sillageParam = "url"

// Config is where the links point. An empty base URL turns its link off.
type Config struct {
	// LucarneURL is Lucarne's base URL, without a trailing slash.
	LucarneURL string
	// LucarneCluster is the cluster name Lucarne's run links carry.
	LucarneCluster string
	// SillageURL is Sillage's base URL, without a trailing slash.
	SillageURL string
	// Namespace is the build Tasks' namespace.
	Namespace string
}

// Links are a build's links; each is empty when it cannot be made.
type Links struct {
	Lucarne string
	Sillage string
}

// For returns b's links: Lucarne's once its Task's UID is known
// (/runs/<cluster>/<namespace>/<uid>, following the latest attempt),
// Sillage's once its Task is named (/open?url=<namespace>/<name>).
func (c Config) For(b store.Build) Links {
	var l Links
	if c.LucarneURL != "" && b.TaskUID != "" {
		l.Lucarne = c.LucarneURL + "/runs/" + url.PathEscape(c.LucarneCluster) + "/" +
			url.PathEscape(c.Namespace) + "/" + url.PathEscape(b.TaskUID)
	}
	if c.SillageURL != "" && b.TaskName != "" {
		q := url.Values{sillageParam: {c.Namespace + "/" + b.TaskName}}
		l.Sillage = c.SillageURL + "/open?" + q.Encode()
	}
	return l
}
