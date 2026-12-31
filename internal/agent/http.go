package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/registry"
	"github.com/pbs-plus/pbs-plus/internal/conf"
	"github.com/pbs-plus/pbs-plus/internal/host"
	"github.com/pbs-plus/pbs-plus/internal/log"
)

var httpClient *http.Client

func AgentHTTPRequest(method, url string, body io.Reader, respBody any) (io.ReadCloser, error) {
	const maxRetries = 3
	const retryDelay = time.Second * 2

	var buf []byte
	if body != nil {
		var err error
		buf, err = io.ReadAll(body)
		if err != nil {
			return nil, fmt.Errorf("AgentHTTPRequest: error reading body -> %w", err)
		}
	}

	var lastErr error

	for attempt := range maxRetries {
		var attemptBody io.Reader
		if body != nil {
			attemptBody = bytes.NewReader(buf)
		}
		result, err := AgentHTTPRequestAttempt(method, url, attemptBody, respBody)
		if err == nil {
			return result, nil
		}

		lastErr = err

		if attempt < maxRetries-1 {
			time.Sleep(retryDelay * time.Duration(attempt+1))
		}
	}

	return nil, fmt.Errorf("AgentHTTPRequest: failed after %d attempts -> %w", maxRetries, lastErr)
}
func AgentHTTPRequestAttempt(method, url string, body io.Reader, respBody any) (io.ReadCloser, error) {
	serverURL, err := registry.GetEntry(registry.CONFIG, "ServerURL", false)
	if err != nil {
		return nil, fmt.Errorf("AgentHTTPRequestAttempt: server url not found -> %w", err)
	}

	parsedServerURL, err := ParseURI(serverURL.Value)
	if err != nil {
		return nil, fmt.Errorf("AgentHTTPRequestAttempt: server url is invalid -> %w", err)
	}

	req, err := http.NewRequestWithContext(
		context.Background(),
		method,
		fmt.Sprintf(
			"https://%s%s%s",
			strings.TrimSuffix(parsedServerURL.Hostname(), ":"),
			conf.AgentAPIPort,
			url,
		),
		body,
	)

	if err != nil {
		return nil, fmt.Errorf("AgentHTTPRequestAttempt: error creating http request -> %w", err)
	}

	hostname, err := host.AgentHostname()
	if err != nil {
		return nil, fmt.Errorf("AgentHTTPRequestAttempt: failed to get hostname -> %w", err)
	}

	req.Header.Add("Content-Type", "application/json")
	req.Header.Add("X-PBS-Agent", hostname)
	req.Header.Add("X-PBS-Plus-Version", conf.Version)

	tlsConfig, err := GetTLSConfig()
	if err != nil {
		return nil, fmt.Errorf("AgentHTTPRequestAttempt: error getting tls config -> %w", err)
	}

	if httpClient == nil {
		httpClient = &http.Client{
			Timeout: time.Second * 30,
			Transport: &http.Transport{
				TLSClientConfig: tlsConfig,
			},
		}
	} else {
		if transport, ok := httpClient.Transport.(*http.Transport); ok {
			transport.TLSClientConfig = tlsConfig
		}
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("AgentHTTPRequestAttempt: error executing http request -> %w", err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var body []byte
		if readBody, err := io.ReadAll(io.LimitReader(resp.Body, 4096)); err == nil {
			body = readBody
		}
		if err := resp.Body.Close(); err != nil {
			log.Error(err, "agent: failed to close response body")
		}
		return nil, fmt.Errorf("AgentHTTPRequestAttempt: server returned status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	if respBody == nil {
		return resp.Body, nil
	}

	defer func() {
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			log.Error(err, "agent: failed to discard response body")
		}
		if err := resp.Body.Close(); err != nil {
			log.Error(err, "agent: failed to close response body")
		}
	}()

	rawBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("AgentHTTPRequestAttempt: error getting body content -> %w", err)
	}

	if err = json.Unmarshal(rawBody, respBody); err != nil {
		return nil, fmt.Errorf("AgentHTTPRequestAttempt: error json unmarshal body content -> %w", err)
	}

	return nil, nil
}
