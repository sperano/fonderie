package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
)

// BuildKitCertFiles are the files FONDERIE_BUILDKIT_CERT_DIR must hold:
// the CA and the client certificate and key of the publish pool.
var BuildKitCertFiles = []string{"ca.crt", "tls.crt", "tls.key"}

var platformPattern = regexp.MustCompile(`^linux/(amd64|arm64)$`)

// checkFile fails unless path is a regular, non-empty file.
func checkFile(name, path string) error {
	info, err := os.Stat(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("%s: %s does not exist", name, path)
	case err != nil:
		return fmt.Errorf("%s: %w", name, err)
	case !info.Mode().IsRegular():
		return fmt.Errorf("%s: %s is not a regular file", name, path)
	case info.Size() == 0:
		return fmt.Errorf("%s: %s is empty", name, path)
	}
	return nil
}

// loadBuildKit reads the builder probe pair: both set or neither.
func (c *Config) loadBuildKit(getenv func(string) string) error {
	if err := allOrNone(getenv, EnvBuildKitServers, EnvBuildKitCertDir); err != nil {
		return err
	}
	raw, dir := getenv(EnvBuildKitServers), getenv(EnvBuildKitCertDir)
	if raw == "" {
		return nil
	}
	servers, err := parseServers(raw)
	if err != nil {
		return err
	}
	c.BuildKitServers = servers
	c.BuildKitCertDir = dir
	return checkCertDir(dir)
}

func parseServers(raw string) (map[string]string, error) {
	var servers map[string]string
	if err := json.Unmarshal([]byte(raw), &servers); err != nil || servers == nil {
		return nil, fmt.Errorf("%s: not a JSON object of platform to tcp://host:port", EnvBuildKitServers)
	}
	if len(servers) == 0 {
		return nil, fmt.Errorf("%s: no servers", EnvBuildKitServers)
	}
	var errs []error
	for _, platform := range slices.Sorted(maps.Keys(servers)) {
		if !platformPattern.MatchString(platform) {
			errs = append(errs, fmt.Errorf("%s: platform %q is neither linux/amd64 nor linux/arm64", EnvBuildKitServers, platform))
			continue
		}
		if !validTCPAddress(servers[platform]) {
			errs = append(errs, fmt.Errorf("%s: %s address %q is not tcp://host:port", EnvBuildKitServers, platform, servers[platform]))
		}
	}
	return servers, errors.Join(errs...)
}

func validTCPAddress(addr string) bool {
	u, err := url.Parse(addr)
	if err != nil || u.Scheme != "tcp" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return false
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil || host == "" {
		return false
	}
	n, err := strconv.Atoi(port)
	return err == nil && allDigits(port) && n > 0 && n <= maxPort
}

func checkCertDir(dir string) error {
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return fmt.Errorf("%s: %s is not a directory", EnvBuildKitCertDir, dir)
	}
	var errs []error
	for _, f := range BuildKitCertFiles {
		errs = append(errs, checkFile(EnvBuildKitCertDir, filepath.Join(dir, f)))
	}
	return errors.Join(errs...)
}
