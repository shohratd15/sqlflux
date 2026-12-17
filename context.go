package sqlflux

import "context"

type ctxRouteScopeKey struct{}

// routeScope bundles all sqlflux routing overrides under a single context key so
// the hot path performs one ctx.Value lookup instead of three separate chain walks.
type routeScope struct {
	forceMaster bool
	hasKey      bool
	key         string
	hasIdx      bool
	idx         int
}

func routeScopeFromContext(ctx context.Context) routeScope {
	if ctx == nil {
		return routeScope{}
	}
	scope, _ := ctx.Value(ctxRouteScopeKey{}).(routeScope)
	return scope
}

// WithMaster returns a derived context that forces all subsequent read queries
// and read-only transactions using this context to execute on the target shard's
// Master node (Read-Your-Writes consistency).
func WithMaster(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	scope := routeScopeFromContext(ctx)
	scope.forceMaster = true
	return context.WithValue(ctx, ctxRouteScopeKey{}, scope)
}

// IsForceMaster reports whether ctx has Master routing forced via WithMaster.
func IsForceMaster(ctx context.Context) bool {
	return routeScopeFromContext(ctx).forceMaster
}

// WithShard returns a derived context carrying a typed shard routing key.
// Used by both *Router and the virtual *sql.DB driver (GORM, sqlx, sqlc, Bun, Ent)
// to route queries to the corresponding shard without changing repository signatures.
func WithShard(ctx context.Context, key string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	scope := routeScopeFromContext(ctx)
	scope.hasKey = true
	scope.key = key
	return context.WithValue(ctx, ctxRouteScopeKey{}, scope)
}

// ShardFromContext extracts the shard routing key attached via WithShard.
func ShardFromContext(ctx context.Context) (string, bool) {
	scope := routeScopeFromContext(ctx)
	return scope.key, scope.hasKey
}

// WithShardIndex returns a derived context pinned to a specific shard index
// in [0, ShardCount()). Takes precedence over WithShard if both are present.
func WithShardIndex(ctx context.Context, idx int) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	scope := routeScopeFromContext(ctx)
	scope.hasIdx = true
	scope.idx = idx
	return context.WithValue(ctx, ctxRouteScopeKey{}, scope)
}

// ShardIndexFromContext extracts the explicit shard index attached via WithShardIndex.
func ShardIndexFromContext(ctx context.Context) (int, bool) {
	scope := routeScopeFromContext(ctx)
	return scope.idx, scope.hasIdx
}
