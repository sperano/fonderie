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
// query or fragment (not even an empty one), returned without its trailing
// slashes; empty when unset.
func baseURL(getenv func(string) string, name string) (string, error) {
	v := getenv(name)
	if v == "" {
		return "", nil
	}
	u, err := url.Parse(v)
	// Any refused value may hold a secret (userinfo, a token in its query,
	// credentials Parse reads as a scheme): every error names the variable
	// only, never the value.
	if err != nil {
		return "", fmt.Errorf("%s: is not a valid URL", name)
	}
	if u.User != nil {
		return "", fmt.Errorf("%s: carries credentials, which a base URL must not", name)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		u.RawQuery != "" || u.ForceQuery || strings.Contains(v, "#") {
		return "", fmt.Errorf("%s: is not an http(s) base URL with a host and no query or fragment", name)
	}
	return strings.TrimRight(v, "/"), nil
}
