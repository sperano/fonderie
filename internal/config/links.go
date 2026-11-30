package config

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// loadLinks reads the Lucarne and Sillage base URLs; the Lucarne URL and
// cluster are set together or not at all.
func (c *Config) loadLinks(getenv func(string) string) error {
	var errs []error
	if err := allOrNone(getenv, EnvLucarneURL, EnvLucarneCluster); err != nil {
		errs = append(errs, err)
	} else if cluster := getenv(EnvLucarneCluster); cluster != "" && !namespacePattern.MatchString(cluster) {
		errs = append(errs, fmt.Errorf("%s: %q is not a DNS label", EnvLucarneCluster, cluster))
	} else {
		c.LucarneCluster = cluster
	}
	var err error
	if c.LucarneURL, err = baseURL(getenv, EnvLucarneURL); err != nil {
		errs = append(errs, err)
	}
	if c.SillageURL, err = baseURL(getenv, EnvSillageURL); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// baseURL reads an http or https URL with a host and no credentials,
// query or fragment, returned without its trailing slashes; empty when
// unset.
func baseURL(getenv func(string) string, name string) (string, error) {
	v := getenv(name)
	if v == "" {
		return "", nil
	}
	u, err := url.Parse(v)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", fmt.Errorf("%s: %q is not an http(s) base URL without credentials, query or fragment", name, v)
	}
	return strings.TrimRight(v, "/"), nil
}
