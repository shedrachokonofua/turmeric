package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

var ErrNotFound = errors.New("turmeric resource not found")

// Problem represents an RFC 9457 Problem Details error from Turmeric.
type Problem struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Detail   string `json:"detail"`
	Instance string `json:"instance,omitempty"`
}

func (p *Problem) Error() string {
	if p.Detail != "" {
		return fmt.Sprintf("turmeric API error (%d %s): %s", p.Status, p.Title, p.Detail)
	}
	return fmt.Sprintf("turmeric API error (%d %s)", p.Status, p.Title)
}

type Client struct {
	Endpoint   string
	Token      string
	ManagedBy  string
	HTTPClient *http.Client
}

func New(endpoint, token, managedBy string) *Client {
	if managedBy == "" {
		managedBy = "opentofu"
	}
	return &Client{
		Endpoint:  strings.TrimRight(endpoint, "/"),
		Token:     token,
		ManagedBy: managedBy,
		HTTPClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

type Response struct {
	StatusCode int
	ETag       string
	Body       []byte
}

func isMutation(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

func (c *Client) Do(ctx context.Context, method, path string, body any, ifMatch string) (*Response, error) {
	var bodyReader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("marshal request body: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.Endpoint+path, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if ifMatch != "" {
		req.Header.Set("If-Match", ifMatch)
	}
	if isMutation(method) && c.ManagedBy != "" {
		req.Header.Set("X-Turmeric-Managed-By", c.ManagedBy)
	}

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("http %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response body: %w", err)
	}

	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if resp.StatusCode >= 400 {
		var p Problem
		if err := json.Unmarshal(respBody, &p); err == nil && (p.Title != "" || p.Detail != "") {
			if p.Status == 0 {
				p.Status = resp.StatusCode
			}
			return nil, &p
		}
		return nil, fmt.Errorf("turmeric API %s %s failed with HTTP %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	return &Response{
		StatusCode: resp.StatusCode,
		ETag:       resp.Header.Get("ETag"),
		Body:       respBody,
	}, nil
}

func (c *Client) DoJSON(ctx context.Context, method, path string, body any, ifMatch string, out any) (string, error) {
	resp, err := c.Do(ctx, method, path, body, ifMatch)
	if err != nil {
		return "", err
	}
	if out != nil && len(resp.Body) > 0 {
		if err := json.Unmarshal(resp.Body, out); err != nil {
			return resp.ETag, fmt.Errorf("decode response: %w", err)
		}
	}
	return resp.ETag, nil
}
