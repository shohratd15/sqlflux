package sqlflux

import "time"

// Option customizes Config when constructing a Router or *sql.DB.
type Option func(*Config)

// WithBalancer sets the read-replica load-balancing strategy.
// When omitted, sqlflux creates an independent RoundRobin balancer per shard.
// A custom Balancer supplied via WithBalancer is shared across all shards.
func WithBalancer(b Balancer) Option {
	return func(c *Config) {
		if b != nil {
			c.balancer = b
		}
	}
}

// WithHooks registers observability callbacks for role transitions, failovers,
// and split-brain detections.
func WithHooks(h Hooks) Option {
	return func(c *Config) {
		c.Hooks = h
	}
}

// WithDetector sets the RoleDetector used for initial discovery, periodic
// HealthChecker probes, and reactive failover.
func WithDetector(d RoleDetector) Option {
	return func(c *Config) {
		if d != nil {
			c.detector = d
		}
	}
}

// WithShardStrategy sets the shard key mapping strategy for multi-shard setups.
func WithShardStrategy(s ShardStrategy) Option {
	return func(c *Config) {
		c.ShardStrategy = s
	}
}

// WithHealthCheckInterval sets the background health-check polling interval.
// Passing 0 explicitly disables the background health-check ticker.
func WithHealthCheckInterval(d time.Duration) Option {
	return func(c *Config) {
		c.HealthCheckInterval = d
		c.healthCheckIntervalSet = true
	}
}

// WithHealthCheckTimeout sets the per-probe timeout used by HealthChecker.
func WithHealthCheckTimeout(d time.Duration) Option {
	return func(c *Config) {
		c.HealthCheckTimeout = d
	}
}

// WithMaxReplicationLag sets the maximum tolerated replica lag before evicting
// a Slave from read rotation.
func WithMaxReplicationLag(d time.Duration) Option {
	return func(c *Config) {
		c.MaxReplicationLag = d
	}
}

// WithReadFromMasterIfNoSlaves controls whether reads fall back to Master when
// no healthy Slaves are available. Enabled by default.
func WithReadFromMasterIfNoSlaves(enabled bool) Option {
	return func(c *Config) {
		c.DisableReadFallback = !enabled
	}
}

// WithIncludeMasterInReads controls whether Master participates in read balancing
// alongside healthy Slaves.
func WithIncludeMasterInReads(enabled bool) Option {
	return func(c *Config) {
		c.IncludeMasterInReads = enabled
	}
}

// WithMultiPrimary enables symmetric multi-writer peer routing (for ClickHouse,
// CockroachDB, YugabyteDB, TiDB) and disables dual-master Split-Brain blocking.
func WithMultiPrimary(enabled bool) Option {
	return func(c *Config) {
		c.MultiPrimary = enabled
	}
}

// WithRetryOnFailover controls reactive role rediscovery and retry on leader failure.
// Enabled by default.
func WithRetryOnFailover(enabled bool) Option {
	return func(c *Config) {
		c.DisableFailoverRetry = !enabled
	}
}

// WithRetryOnReadError controls whether idempotent SELECT queries retry once on
// another healthy Slave after a transport failure. Enabled by default.
func WithRetryOnReadError(enabled bool) Option {
	return func(c *Config) {
		c.DisableReadRetry = !enabled
	}
}

// WithCloseExternalPools controls whether Router.Close closes externally supplied
// NodeConfig.DB pools.
func WithCloseExternalPools(enabled bool) Option {
	return func(c *Config) {
		c.CloseExternalPools = enabled
	}
}
