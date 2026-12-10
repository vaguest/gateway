package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/local/antigravity-gateway/internal/config"
	"github.com/local/antigravity-gateway/internal/modelmap"
	"github.com/local/antigravity-gateway/internal/pool"
	"github.com/local/antigravity-gateway/internal/server"
	"github.com/local/antigravity-gateway/internal/upstream"
	"github.com/local/antigravity-gateway/internal/upstream/oauth"
)

func main() {
	var (
		cfgPath   = flag.String("config", "config/gateway.yaml", "配置文件路径")
		acctPath  = flag.String("accounts", "config/accounts.json", "账号文件路径")
		authURL   = flag.Bool("auth-url", false, "打印授权链接并以授权码模式完成登录")
		code      = flag.String("code", "", "授权回调里的 code（配合 -auth-url）")
		ttl       = flag.Duration("recover", 15*time.Second, "冷却账号恢复检查间隔")
		dumpDir   = flag.String("dump", "", "把上游原始请求/响应落盘到该目录（抓包核对用，含凭据勿外传）")
	)
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("加载配置失败: %v", err)
	}

	if *authURL && *code == "" {
		fmt.Println("在浏览器打开以下链接完成授权，然后把回调 URL 里的 code 用 -code 传回来：")
		fmt.Println(oauthAuthURL())
		return
	}

	accounts, err := loadAccountsOrFail(*acctPath)
	if err != nil {
		log.Fatalf("加载账号失败: %v", err)
	}

	p := pool.NewPool(pool.DefaultPoolConfig(), accounts)
	srv := server.New(cfg, p)
	if *dumpDir != "" {
		if d := upstream.NewDumper(*dumpDir); d != nil {
			srv.SetDumper(d)
			log.Printf("上游报文落盘已开启: %s", *dumpDir)
		} else {
			log.Printf("报文落盘目录创建失败，已跳过: %s", *dumpDir)
		}
	}

	// 后台：冷却账号恢复与配置热加载
	watchCtx, cancelWatch := context.WithCancel(context.Background())
	defer cancelWatch()

	go func() {
		t := time.NewTicker(*ttl)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				p.Recover()
			case <-watchCtx.Done():
				return
			}
		}
	}()

	go modelmap.WatchConfigFile(watchCtx, *cfgPath, 2*time.Second, func(newCfg *config.Config) {
		if err := srv.ReloadConfig(newCfg); err != nil {
			log.Printf("配置热加载失败（保留旧配置）: %v", err)
			return
		}
		log.Printf("配置已热加载: %s (模型条目=%d, 正则规则=%d)", *cfgPath, len(newCfg.Models.Entries), len(newCfg.Models.PatternRules))
	})

	httpSrv := &http.Server{
		Addr:              cfg.Server.Addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: cfg.Server.ReadHeader,
	}

	go func() {
		log.Printf("gateway 启动于 http://%s", cfg.Server.Addr)
		log.Printf("上游端点: %v", cfg.Upstream.Endpoints)
		log.Printf("账号数: %d", len(accounts))
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP 服务失败: %v", err)
		}
	}()

	// 首次启动自动做一次项目发现
	go func() {
		time.Sleep(500 * time.Millisecond)
		created, failed, derr := srv.Discover(context.Background())
		log.Printf("项目发现: 成功 %d / 失败 %d (%v)", created, failed, derr)
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(ctx)
	log.Println("已退出")
}

func loadAccountsOrFail(path string) ([]*pool.Account, error) {
	abs, _ := filepath.Abs(path)
	accs, err := pool.LoadAccounts(abs)
	if err != nil {
		return nil, fmt.Errorf("%s: %w（参考 config/accounts.example.json）", abs, err)
	}
	log.Printf("已加载 %d 个账号 <- %s", len(accs), abs)
	return accs, nil
}

func oauthAuthURL() string {
	return oauth.AuthURL("", "")
}
