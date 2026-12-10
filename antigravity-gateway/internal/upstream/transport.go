package upstream

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	utls "github.com/refraction-networking/utls"
	"golang.org/x/net/http2"
	"golang.org/x/net/proxy"
)

// transportPool 按出口代理地址（"" 表示直连）缓存独立的 *http.Client，
// 实现“一账号一出口 IP”并支持 Chrome uTLS（JA3/JA4 + HTTP/2 ALPN）指纹拟真。
type transportPool struct {
	mu             sync.RWMutex
	clients        map[string]*http.Client
	connectTimeout time.Duration
	fingerprint    string
}

func newTransportPool(connectTimeout time.Duration, fingerprint string) *transportPool {
	if connectTimeout <= 0 {
		connectTimeout = 10 * time.Second
	}
	if fingerprint == "" {
		fingerprint = "chrome"
	}
	return &transportPool{
		clients:        make(map[string]*http.Client),
		connectTimeout: connectTimeout,
		fingerprint:    strings.ToLower(strings.TrimSpace(fingerprint)),
	}
}

// clientFor 返回对应出口代理的 *http.Client（相同 egress 复用连接池）。
func (tp *transportPool) clientFor(egress string) (*http.Client, error) {
	key := strings.TrimSpace(egress)
	tp.mu.RLock()
	if c, ok := tp.clients[key]; ok {
		tp.mu.RUnlock()
		return c, nil
	}
	tp.mu.RUnlock()

	c, err := tp.buildClient(key)
	if err != nil {
		return nil, err
	}

	tp.mu.Lock()
	if existing, ok := tp.clients[key]; ok {
		tp.mu.Unlock()
		return existing, nil
	}
	tp.clients[key] = c
	tp.mu.Unlock()
	return c, nil
}

func (tp *transportPool) buildClient(egress string) (*http.Client, error) {
	var proxyURL *url.URL
	if egress != "" {
		raw := egress
		if !strings.Contains(raw, "://") {
			raw = "http://" + raw
		}
		u, err := url.Parse(raw)
		if err != nil {
			return nil, fmt.Errorf("无效的账号出口代理 %q: %w", egress, err)
		}
		proxyURL = u
	}

	baseDialer := (&net.Dialer{Timeout: tp.connectTimeout, KeepAlive: 30 * time.Second}).DialContext
	rawDialer := tp.makeRawDialer(proxyURL)

	// 明文 HTTP 与禁用指纹时走标准 http.Transport：
	// HTTP/HTTPS 代理交由 stdTr.Proxy 原生处理（避免与 dialHTTPConnect 叠加）；SOCKS5 走 rawDialer。
	stdDialer := baseDialer
	if proxyURL != nil && (strings.EqualFold(proxyURL.Scheme, "socks5") || strings.EqualFold(proxyURL.Scheme, "socks5h")) {
		stdDialer = rawDialer
	}
	stdTr := &http.Transport{
		DialContext:           stdDialer,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   tp.connectTimeout,
		ExpectContinueTimeout: time.Second,
	}
	if proxyURL != nil && (strings.EqualFold(proxyURL.Scheme, "http") || strings.EqualFold(proxyURL.Scheme, "https")) {
		stdTr.Proxy = http.ProxyURL(proxyURL)
	}

	if tp.fingerprint == "none" || tp.fingerprint == "off" {
		return &http.Client{Transport: stdTr}, nil
	}

	rt := &utlsRoundTripper{
		httpTr:    stdTr,
		h2Tr:      &http2.Transport{AllowHTTP: false, ReadIdleTimeout: 30 * time.Second, PingTimeout: 15 * time.Second},
		h1Tr:      &http.Transport{MaxIdleConns: 32, MaxIdleConnsPerHost: 8, IdleConnTimeout: 90 * time.Second},
		rawDialer: rawDialer,
		proxyURL:  proxyURL,
		timeout:   tp.connectTimeout,
	}
	rt.h2Tr.DialTLSContext = rt.dialUTLS
	rt.h1Tr.DialTLSContext = rt.dialUTLSHTTP1

	return &http.Client{Transport: rt}, nil
}

func (tp *transportPool) makeRawDialer(proxyURL *url.URL) func(ctx context.Context, network, addr string) (net.Conn, error) {
	base := &net.Dialer{Timeout: tp.connectTimeout, KeepAlive: 30 * time.Second}
	if proxyURL == nil {
		return base.DialContext
	}
	switch strings.ToLower(proxyURL.Scheme) {
	case "socks5", "socks5h":
		var auth *proxy.Auth
		if proxyURL.User != nil {
			pw, _ := proxyURL.User.Password()
			auth = &proxy.Auth{User: proxyURL.User.Username(), Password: pw}
		}
		socksDialer, err := proxy.SOCKS5("tcp", proxyURL.Host, auth, base)
		if err != nil {
			return func(ctx context.Context, network, addr string) (net.Conn, error) {
				return nil, fmt.Errorf("SOCKS5 代理初始化失败: %w", err)
			}
		}
		if cd, ok := socksDialer.(proxy.ContextDialer); ok {
			return cd.DialContext
		}
		return func(ctx context.Context, network, addr string) (net.Conn, error) {
			return socksDialer.Dial(network, addr)
		}
	case "http", "https":
		return func(ctx context.Context, network, addr string) (net.Conn, error) {
			return dialHTTPConnect(ctx, base, proxyURL, addr)
		}
	default:
		return base.DialContext
	}
}

// dialHTTPConnect 通过 HTTP/HTTPS 代理建立 CONNECT 隧道，供 uTLS 在隧道内完成 Chrome TLS 握手。
func dialHTTPConnect(ctx context.Context, base *net.Dialer, proxyURL *url.URL, targetAddr string) (net.Conn, error) {
	conn, err := base.DialContext(ctx, "tcp", proxyURL.Host)
	if err != nil {
		return nil, err
	}
	if strings.EqualFold(proxyURL.Scheme, "https") {
		tlsConn := tls.Client(conn, &tls.Config{ServerName: proxyURL.Hostname()})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			conn.Close()
			return nil, err
		}
		conn = tlsConn
	}

	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Opaque: targetAddr},
		Host:   targetAddr,
		Header: make(http.Header),
	}
	if proxyURL.User != nil {
		pw, _ := proxyURL.User.Password()
		cred := base64.StdEncoding.EncodeToString([]byte(proxyURL.User.Username() + ":" + pw))
		req.Header.Set("Proxy-Authorization", "Basic "+cred)
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
		defer conn.SetDeadline(time.Time{})
	}
	if err := req.Write(conn); err != nil {
		conn.Close()
		return nil, err
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		conn.Close()
		return nil, err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		conn.Close()
		return nil, fmt.Errorf("代理 CONNECT 失败: %s", resp.Status)
	}
	return conn, nil
}

// utlsRoundTripper 对 HTTPS 请求使用 Chrome uTLS（JA3/JA4）与 HTTP/2，
// 对明文 HTTP 请求（含本地测试服务）透传给标准 http.Transport。
type utlsRoundTripper struct {
	httpTr    *http.Transport
	h2Tr      *http2.Transport
	h1Tr      *http.Transport
	rawDialer func(ctx context.Context, network, addr string) (net.Conn, error)
	proxyURL  *url.URL
	timeout   time.Duration
}

func (u *utlsRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL == nil || !strings.EqualFold(req.URL.Scheme, "https") {
		return u.httpTr.RoundTrip(req)
	}
	resp, err := u.h2Tr.RoundTrip(req)
	if err != nil && isALPNNotH2(err) {
		return u.h1Tr.RoundTrip(req)
	}
	return resp, err
}

func isALPNNotH2(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "alpn") || strings.Contains(s, "unexpected alpn") || strings.Contains(s, "not h2")
}

func (u *utlsRoundTripper) dialUTLS(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
	return u.handshakeUTLS(ctx, network, addr, false)
}

func (u *utlsRoundTripper) dialUTLSHTTP1(ctx context.Context, network, addr string) (net.Conn, error) {
	return u.handshakeUTLS(ctx, network, addr, true)
}

func (u *utlsRoundTripper) handshakeUTLS(ctx context.Context, network, addr string, forceHTTP1 bool) (net.Conn, error) {
	rawConn, err := u.rawDialer(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}

	uCfg := &utls.Config{
		ServerName: host,
		MinVersion: tls.VersionTLS12,
	}
	uConn := utls.UClient(rawConn, uCfg, utls.HelloChrome_Auto)
	if forceHTTP1 {
		// 仅当远端不支持 h2 时回落到 HTTP/1.1 ALPN
		spec, specErr := utls.UTLSIdToSpec(utls.HelloChrome_Auto)
		if specErr == nil {
			for _, ext := range spec.Extensions {
				if alpn, ok := ext.(*utls.ALPNExtension); ok {
					alpn.AlpnProtocols = []string{"http/1.1"}
				}
			}
			_ = uConn.ApplyPreset(&spec)
		}
	}

	hCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && u.timeout > 0 {
		hCtx, cancel = context.WithTimeout(ctx, u.timeout)
		defer cancel()
	}
	if err := uConn.HandshakeContext(hCtx); err != nil {
		rawConn.Close()
		return nil, err
	}
	if !forceHTTP1 {
		proto := uConn.ConnectionState().NegotiatedProtocol
		if proto != "h2" {
			uConn.Close()
			return nil, fmt.Errorf("unexpected ALPN protocol %q (not h2)", proto)
		}
	}
	return uConn, nil
}
