// Package contract 存放跨包共享的窄接口，避免 upstream 与 pool 互相导入。
package contract

import "context"

// AccountLike 是上游发现流程需要的账号视图。
type AccountLike interface {
	GetID() string
	GetProject() string
	GetEgress() string
	SetProject(string)
	SetTier(string)
	GetToken(ctx context.Context) (string, error)
}
