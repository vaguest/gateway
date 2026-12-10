// mitmprobe 是只用于本地抓包的 HTTPS 中间人代理。
// 目的：看清官方客户端到底发了哪些 header / body 字段（流式版本门禁就藏在这里）。
// CA 只在本机临时生成，不写系统信任库；报文只落本地目录。
package main

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type proxy struct {
	caCert  *x509.Certificate
	caKey   *rsa.PrivateKey
	dir     string
	seq     atomic.Int64
	filter  string
	leafMu  sync.Mutex
	leaves  map[string]*tls.Certificate
}

func main() {
	addr := flag.String("addr", "127.0.0.1:8888", "监听地址")
	dir := flag.String("dir", "/tmp/mitm", "落盘目录")
	filter := flag.String("filter", "", "只记录 host 含该串的请求（空=全部）")
	flag.Parse()

	p := &proxy{dir: *dir, filter: *filter, leaves: map[string]*tls.Certificate{}}
	if err := os.MkdirAll(p.dir, 0o700); err != nil {
		log.Fatal(err)
	}
	if err := p.loadOrCreateCA(); err != nil {
		log.Fatal(err)
	}

	log.Printf("MITM 代理监听 %s", *addr)
	log.Printf("CA 证书: %s/mitm-ca.pem", p.dir)
	log.Printf("落盘目录: %s", p.dir)
	log.Fatal((&http.Server{Addr: *addr, Handler: http.HandlerFunc(p.handle)}).ListenAndServe())
}

func (p *proxy) loadOrCreateCA() error {
	certPath := filepath.Join(p.dir, "mitm-ca.pem")
	keyPath := filepath.Join(p.dir, "mitm-ca.key")

	if b, err := os.ReadFile(certPath); err == nil {
		if kb, err := os.ReadFile(keyPath); err == nil {
			cb, _ := pem.Decode(b)
			kb2, _ := pem.Decode(kb)
			if cb != nil && kb2 != nil {
				cert, e1 := x509.ParseCertificate(cb.Bytes)
				key, e2 := x509.ParsePKCS1PrivateKey(kb2.Bytes)
				if e1 == nil && e2 == nil {
					p.caCert, p.caKey = cert, key
					return nil
				}
			}
		}
	}

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: "mitmprobe local CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(30 * 24 * time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return err
	}
	cert, _ := x509.ParseCertificate(der)
	p.caCert, p.caKey = cert, key

	cf, _ := os.Create(certPath)
	pem.Encode(cf, &pem.Block{Type: "CERTIFICATE", Bytes: der})
	cf.Close()
	kf, _ := os.Create(keyPath)
	pem.Encode(kf, &pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	kf.Close()
	return nil
}

func (p *proxy) leafFor(host string) (*tls.Certificate, error) {
	p.leafMu.Lock()
	defer p.leafMu.Unlock()
	if c, ok := p.leaves[host]; ok {
		return c, nil
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: host},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(7 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{host},
	}
	if ip := net.ParseIP(host); ip != nil {
		tmpl.IPAddresses = []net.IP{ip}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &key.PublicKey, p.caKey)
	if err != nil {
		return nil, err
	}
	c := &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	p.leaves[host] = c
	return c, nil
}

func (p *proxy) handle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodConnect {
		p.forward(w, r, hostOf(r.Host))
		return
	}
	host := hostOf(r.Host)

	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijack unsupported", 500)
		return
	}
	conn, _, err := hj.Hijack()
	if err != nil {
		return
	}
	if _, err := conn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n")); err != nil {
		conn.Close()
		return
	}

	cert, err := p.leafFor(host)
	if err != nil {
		conn.Close()
		return
	}
	// 客户端侧：同时提供 h2 与 h1，尽量不让客户端降级
	tlsConn := tls.Server(conn, &tls.Config{
		Certificates: []tls.Certificate{*cert},
		NextProtos:   []string{"h2", "http/1.1"},
	})
	if err := tlsConn.Handshake(); err != nil {
		conn.Close()
		return
	}

	one := &singleListener{conn: tlsConn, ready: make(chan net.Conn, 1)}
	one.ready <- tlsConn
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, rr *http.Request) {
		p.forward(w, rr, host)
	})}
	_ = srv.Serve(one)
	tlsConn.Close()
}

type singleListener struct {
	conn  net.Conn
	ready chan net.Conn
	once  sync.Once
}

func (l *singleListener) Accept() (net.Conn, error) {
	c, ok := <-l.ready
	if !ok {
		return nil, io.EOF
	}
	return c, nil
}
func (l *singleListener) Close() error   { l.once.Do(func() { close(l.ready) }); return nil }
func (l *singleListener) Addr() net.Addr { return l.conn.LocalAddr() }

func hostOf(h string) string {
	if x, _, err := net.SplitHostPort(h); err == nil {
		return x
	}
	return h
}

func (p *proxy) forward(w http.ResponseWriter, r *http.Request, host string) {
	body, _ := io.ReadAll(io.LimitReader(r.Body, 32<<20))
	r.Body.Close()

	u := *r.URL
	u.Scheme = "https"
	if u.Host == "" {
		u.Host = r.Host
	}
	req, err := http.NewRequest(r.Method, u.String(), strings.NewReader(string(body)))
	if err != nil {
		http.Error(w, err.Error(), 502)
		return
	}
	req.Header = r.Header.Clone()
	req.Header.Del("Proxy-Connection")
	req.Header.Del("Accept-Encoding") // 让传输层自己解压，便于记录可读报文

	tr := &http.Transport{
		ForceAttemptHTTP2:   true,
		TLSClientConfig:     &tls.Config{},
		MaxIdleConnsPerHost: 4,
	}
	resp, err := tr.RoundTrip(req)
	if err != nil {
		p.dumpErr(host, r, body, err)
		http.Error(w, err.Error(), 502)
		return
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 32<<20))

	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	w.Write(raw)

	if p.filter == "" || strings.Contains(host, p.filter) {
		p.dump(host, r, body, resp, raw)
	}
}

func (p *proxy) dump(host string, r *http.Request, reqBody []byte, resp *http.Response, respBody []byte) {
	n := p.seq.Add(1)
	base := filepath.Join(p.dir, fmt.Sprintf("%03d-%s", n, sanitize(host)))

	var sb strings.Builder
	fmt.Fprintf(&sb, "%s %s HTTP/1.1\r\nHost: %s\r\n", r.Method, r.URL.RequestURI(), r.Host)
	keys := make([]string, 0, len(r.Header))
	for k := range r.Header {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(&sb, "%s: %s\r\n", k, strings.Join(r.Header.Values(k), ", "))
	}
	sb.WriteString("\r\n")
	sb.Write(reqBody)
	os.WriteFile(base+"-req.http", []byte(sb.String()), 0o600)

	var rb strings.Builder
	fmt.Fprintf(&rb, "HTTP/1.1 %d\r\n", resp.StatusCode)
	rk := make([]string, 0, len(resp.Header))
	for k := range resp.Header {
		rk = append(rk, k)
	}
	sort.Strings(rk)
	for _, k := range rk {
		fmt.Fprintf(&rb, "%s: %s\r\n", k, strings.Join(resp.Header.Values(k), ", "))
	}
	rb.WriteString("\r\n")
	rb.Write(respBody)
	os.WriteFile(base+"-resp.http", []byte(rb.String()), 0o600)

	log.Printf("[%03d] %s %s%s -> %d (%d B)", n, r.Method, host, r.URL.Path, resp.StatusCode, len(respBody))
}

func (p *proxy) dumpErr(host string, r *http.Request, reqBody []byte, err error) {
	n := p.seq.Add(1)
	base := filepath.Join(p.dir, fmt.Sprintf("%03d-%s", n, sanitize(host)))
	os.WriteFile(base+"-error.txt", []byte(err.Error()+"\n\n"+string(reqBody)), 0o600)
	log.Printf("[%03d] %s %s%s -> ERROR %v", n, r.Method, host, r.URL.Path, err)
}

func sanitize(s string) string {
	return strings.NewReplacer(":", "_", "/", "_").Replace(s)
}
