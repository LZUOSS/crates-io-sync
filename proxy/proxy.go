// Package proxy builds HTTP transports with proxy support.
package proxy

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"golang.org/x/net/proxy"
)

// ErrProxyConfig indicates an invalid proxy configuration.
type ErrProxyConfig struct{ Message string }

// Error implements error.
func (e ErrProxyConfig) Error() string { return e.Message }

// NewHTTPClient creates an HTTP client using explicit proxyURL or environment proxy variables.
func NewHTTPClient(proxyURL string, concurrentTransfers ...int) (*http.Client, error) {
	maxIdleConnsPerHost := 16
	if len(concurrentTransfers) > 0 && concurrentTransfers[0] > 0 {
		maxIdleConnsPerHost = concurrentTransfers[0]
	}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          max(100, maxIdleConnsPerHost*2),
		MaxIdleConnsPerHost:   maxIdleConnsPerHost,
		DisableCompression:    true,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	if proxyURL != "" {
		u, err := url.Parse(proxyURL)
		if err != nil {
			return nil, ErrProxyConfig{Message: fmt.Sprintf("invalid proxy url: %v", err)}
		}
		scheme := strings.ToLower(u.Scheme)
		switch scheme {
		case "http", "https":
			transport.Proxy = http.ProxyURL(u)
		case "socks5", "socks5h":
			dialer, err := proxy.FromURL(u, proxy.Direct)
			if err != nil {
				return nil, ErrProxyConfig{Message: fmt.Sprintf("invalid socks5 proxy: %v", err)}
			}
			ctxDialer, ok := dialer.(proxy.ContextDialer)
			if !ok {
				ctxDialer = contextDialer{dialer: dialer}
			}
			transport.Proxy = nil
			transport.DialContext = ctxDialer.DialContext
		default:
			return nil, ErrProxyConfig{Message: "unsupported proxy scheme: " + u.Scheme}
		}
	}

	return &http.Client{Transport: transport, Timeout: 0}, nil
}

type contextDialer struct{ dialer proxy.Dialer }

func (d contextDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	type result struct {
		conn net.Conn
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		conn, err := d.dialer.Dial(network, address)
		ch <- result{conn: conn, err: err}
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		return res.conn, res.err
	}
}
