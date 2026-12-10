package upstream

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

// Dumper 把真实的上游请求与响应原样落盘，用于抓包核对与回归。
// 只记录 HTTP 报文（含 body），落盘权限 0600，路径下不要提交到任何仓库。
type Dumper struct {
	dir  string
	seq  atomic.Int64
	mu   chan struct{}
}

// NewDumper 创建落盘器；dir 为空时返回 nil（关闭）。
func NewDumper(dir string) *Dumper {
	if strings.TrimSpace(dir) == "" {
		return nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil
	}
	d := &Dumper{dir: dir, mu: make(chan struct{}, 1)}
	d.mu <- struct{}{}
	return d
}

// DumpResult 让调用方拿到本次落盘的文件前缀（便于把响应体也写进去）。
type DumpResult struct {
	path string
}

// DumpRequest 写请求报文，返回响应要写入的文件前缀。
func (d *Dumper) DumpRequest(req *http.Request, body []byte) *DumpResult {
	if d == nil {
		return nil
	}
	<-d.mu
	defer func() { d.mu <- struct{}{} }()

	n := d.seq.Add(1)
	base := filepath.Join(d.dir, fmt.Sprintf("%s-%03d", time.Now().Format("20060102-150405"), n))
	path := base + "-req.http"

	var sb strings.Builder
	fmt.Fprintf(&sb, "%s %s HTTP/1.1\r\n", req.Method, req.URL.RequestURI())
	fmt.Fprintf(&sb, "Host: %s\r\n", req.URL.Host)
	// 头部按固定顺序输出，便于 diff
	for _, k := range sortedKeys(req.Header) {
		// 凭据脱敏：只留前 8 位
		v := strings.Join(req.Header.Values(k), ", ")
		if strings.EqualFold(k, "Authorization") {
			v = redactToken(v)
		}
		fmt.Fprintf(&sb, "%s: %s\r\n", k, v)
	}
	sb.WriteString("\r\n")
	if len(body) > 0 {
		sb.Write(body)
	}
	_ = os.WriteFile(path, []byte(sb.String()), 0o600)
	return &DumpResult{path: base}
}

// WriteResponse 写响应报文（流式会全量落盘）。
func (d *Dumper) WriteResponse(r *DumpResult, status int, header http.Header, body []byte) {
	if d == nil || r == nil {
		return
	}
	<-d.mu
	defer func() { d.mu <- struct{}{} }()

	var sb strings.Builder
	fmt.Fprintf(&sb, "HTTP/1.1 %d\r\n", status)
	for _, k := range sortedKeys(header) {
		fmt.Fprintf(&sb, "%s: %s\r\n", k, strings.Join(header.Values(k), ", "))
	}
	sb.WriteString("\r\n")
	sb.Write(body)
	_ = os.WriteFile(r.path+"-resp.http", []byte(sb.String()), 0o600)
}

// TeeBody 把流式响应边读边落盘，Close 时收尾。
type TeeBody struct {
	io.ReadCloser
	w    io.WriteCloser
	file *os.File
}

// openStream 打开流式落盘文件并写好响应头，返回可写入的文件句柄。
func (d *Dumper) openStream(r *DumpResult, status int, header http.Header) io.WriteCloser {
	if d == nil || r == nil {
		return nil
	}
	f, err := os.Create(r.path + "-stream.http")
	if err != nil {
		return nil
	}
	fmt.Fprintf(f, "HTTP/1.1 %d\r\n", status)
	for _, k := range sortedKeys(header) {
		fmt.Fprintf(f, "%s: %s\r\n", k, strings.Join(header.Values(k), ", "))
	}
	f.WriteString("\r\n")
	return f
}

// WrapReader 把已有 reader 与落盘文件拼起来。
func WrapReader(r io.Reader, file io.WriteCloser) io.ReadCloser {
	return &multiReadCloser{r: io.TeeReader(r, file), f: file}
}

type multiReadCloser struct {
	r io.Reader
	f io.WriteCloser
}

func (m *multiReadCloser) Read(p []byte) (int, error) { return m.r.Read(p) }
func (m *multiReadCloser) Close() error {
	err := m.f.Close()
	return err
}

func sortedKeys(h http.Header) []string {
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	// 简单插入排序，头部数量很少
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

func redactToken(v string) string {
	if len(v) <= 20 {
		return "<redacted>"
	}
	return v[:14] + "...<redacted>"
}

// DumpJSON 便于测试与调试：把任意结构落成可读 JSON。
func DumpJSON(v any) string {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return ""
	}
	return string(b)
}
