package github

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	// APIURL is GitHub's REST API.
	APIURL = "https://api.github.com"
	// HTTPTimeout bounds every GitHub call.
	HTTPTimeout = 30 * time.Second
	// mediaType and apiVersion are the REST API's recommended Accept and
	// X-GitHub-Api-Version headers.
	mediaType  = "application/vnd.github+json"
	apiVersion = "2022-11-28"
	userAgent  = "fonderie"
	// maxResponse bounds a REST answer read; a 100-run check-runs page is
	// well under it. A comparison whose patches pass it fails to decode.
	maxResponse = 8 << 20
	// maxErrorBody bounds the error body read for its message.
	maxErrorBody = 16 << 10
)

// TokenFunc returns the token a call is made with.
type TokenFunc func(ctx context.Context) (string, error)

// Client reads the REST API with installation tokens.
type Client struct {
	api   string
	http  *http.Client
	token TokenFunc
}

// NewClient returns a client of the REST API at apiURL (no trailing slash).
func NewClient(apiURL string, httpClient *http.Client, token TokenFunc) *Client {
	return &Client{api: apiURL, http: httpClient, token: token}
}

// get decodes the JSON answer of GET path?query into out. Errors name the
// path and status, never the token.
func (c *Client) get(ctx context.Context, path string, query url.Values, out any) error {
	token, err := c.token(ctx)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, HTTPTimeout)
	defer cancel()
	target := c.api + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return fmt.Errorf("github: GET %s: %w", path, err)
	}
	setHeaders(req, "Bearer "+token)
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("github: GET %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("github: GET %s: %s%s", path, resp.Status, errorMessage(resp.Body))
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponse)).Decode(out); err != nil {
		return fmt.Errorf("github: GET %s: decoding the response: %w", path, err)
	}
	return nil
}

func setHeaders(req *http.Request, authorization string) {
	req.Header.Set("Authorization", authorization)
	req.Header.Set("Accept", mediaType)
	req.Header.Set("X-GitHub-Api-Version", apiVersion)
	req.Header.Set("User-Agent", userAgent)
}

// errorMessage is ": <message>" of a GitHub error body, else empty.
func errorMessage(body io.Reader) string {
	var res struct {
		Message string `json:"message"`
	}
	if err := json.NewDecoder(io.LimitReader(body, maxErrorBody)).Decode(&res); err != nil || res.Message == "" {
		return ""
	}
	return ": " + res.Message
}

// repoPath is /repos/<owner>/<name> with each part escaped.
func repoPath(repository string) string {
	owner, name, _ := strings.Cut(repository, "/")
	return "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(name)
}
