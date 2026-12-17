package sqlflux

import (
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/shohratd15/sqlflux/internal/topology"
)

// Default configuration values and bounds applied when omitted or validated.
const (
	DefaultHealthCheckInterval         = 2 * time.Second
	DefaultHealthCheckTimeout          = 1 * time.Second
	DefaultHealthCheckFailureThreshold = topology.DefaultHealthCheckFailureThreshold
	DefaultMaxFailoverRetries          = 1
	DefaultCircuitBreakerThreshold     = uint64(3)
	DefaultCircuitBreakerCooldown      = 5 * time.Second
	DefaultNodeWeight                  = topology.DefaultNodeWeight
	MaxNodeWeight                      = topology.MaxNodeWeight
)

// NodeRole describes the runtime or configured role of a database node.
type NodeRole int32

const (
	// RoleUnknown indicates that the node role has not yet been discovered
	// or the node is currently unreachable.
	RoleUnknown NodeRole = iota

	// RoleMaster indicates a primary read-write database node.
	RoleMaster

	// RoleSlave indicates a read-only replica database node.
	RoleSlave
)

// String returns a human-readable representation of the role.
func (r NodeRole) String() string {
	switch r {
	case RoleMaster:
		return "master"
	case RoleSlave:
		return "slave"
	default:
		return "unknown"
	}
}

func (r NodeRole) isValid() bool {
	return r == RoleUnknown || r == RoleMaster || r == RoleSlave
}

// ShardStrategy selects how shard keys map to shards in a multi-shard Router.
type ShardStrategy int

const (
	// ShardStrategyModulo maps shard keys using fnv64a(key) % numShards.
	ShardStrategyModulo ShardStrategy = iota

	// ShardStrategyConsistentHash maps shard keys onto a consistent hash ring
	// with virtual nodes to minimize key movement when shard counts change.
	ShardStrategyConsistentHash
)

// String returns a human-readable representation of the shard strategy.
func (s ShardStrategy) String() string {
	switch s {
	case ShardStrategyModulo:
		return "modulo"
	case ShardStrategyConsistentHash:
		return "consistent_hash"
	default:
		return "unknown"
	}
}

func (s ShardStrategy) isValid() bool {
	return s == ShardStrategyModulo || s == ShardStrategyConsistentHash
}

// PoolConfig configures underlying *sql.DB connection pool limits.
type PoolConfig struct {
	// MaxOpenConns sets the maximum number of open connections per node pool.
	MaxOpenConns int

	// MaxIdleConns sets the maximum number of idle connections per node pool.
	MaxIdleConns int

	// ConnMaxLifetime sets the maximum duration a connection may be reused.
	ConnMaxLifetime time.Duration

	// ConnMaxIdleTime sets the maximum duration a connection may sit idle.
	ConnMaxIdleTime time.Duration
}

// NodeConfig defines a single database node within a shard.
// Exactly one of DSN or DB must be provided.
type NodeConfig struct {
	// DSN is the data source name passed to sql.Open. Pools opened from DSN
	// are owned by sqlflux and closed on Router.Close.
	DSN string

	// DB is a pre-configured external *sql.DB pool (e.g. custom TLS or Cloud IAM).
	// External pools are not closed on Router.Close unless CloseExternalPools is true.
	DB *sql.DB

	// Role is the initial or static role of the node. Used directly by
	// StaticRoleDetector and updated automatically by dynamic detectors.
	Role NodeRole

	// Weight sets the relative read-balancing weight for heterogeneous replicas.
	// Values <= 0 default to DefaultNodeWeight (1); values must not exceed MaxNodeWeight (100).
	Weight int

	// DriverName optionally overrides Config.DriverName for this node.
	DriverName string

	// Pool optionally overrides Config.Pool for this node.
	Pool *PoolConfig
}

// ShardConfig defines a logical database shard containing one or more nodes.
type ShardConfig struct {
	// ID is an optional stable shard identifier used in diagnostics, hooks,
	// and ConsistentHash ring keys. If all shards leave ID at 0, positional
	// slice indices (0..N-1) are assigned. Explicit IDs must be non-negative and unique.
	ID int

	// Nodes lists all database instances belonging to this shard.
	Nodes []NodeConfig
}

// Config configures a sqlflux Router or virtual *sql.DB.
// A zero-value Config literal has safe production defaults enabled for read fallback,
// failover retry, and read retry; use the Disable* fields (or With* options) to opt out.
type Config struct {
	// DriverName is the registered Go database/sql driver name (e.g. "pgx", "mysql", "clickhouse").
	DriverName string

	// Shards defines one or more database shards.
	Shards []ShardConfig

	// ShardStrategy selects Modulo or ConsistentHash when len(Shards) > 1.
	ShardStrategy ShardStrategy

	// HealthCheckInterval sets how often the background HealthChecker probes nodes.
	// When zero and a dynamic RoleDetector is configured, defaults to 2s.
	HealthCheckInterval time.Duration

	// HealthCheckTimeout bounds each individual node health/role probe.
	// Defaults to 1s.
	HealthCheckTimeout time.Duration

	// HealthCheckFailureThreshold is the number of consecutive failed health probes
	// before a previously healthy node is evicted from topology (retaining its last
	// known role until the threshold is reached). Defaults to 3.
	HealthCheckFailureThreshold int

	// DisableReadFallback prevents falling back read queries to Master when no
	// healthy Slaves are available. By default (false), fallback is enabled.
	// Single-node clusters always serve reads from their sole node regardless of this flag.
	DisableReadFallback bool

	// IncludeMasterInReads includes Master in read balancing alongside healthy Slaves.
	IncludeMasterInReads bool

	// MultiPrimary enables symmetric peer/multi-writer routing for distributed SQL
	// engines (ClickHouse, CockroachDB, YugabyteDB, TiDB) where every healthy node
	// accepts both reads and writes and Split-Brain Guard is disabled.
	MultiPrimary bool

	// DisableFailoverRetry disables reactive role rediscovery and retry on leader
	// failure. By default (false), reactive failover retry is enabled (never mid-transaction).
	DisableFailoverRetry bool

	// MaxFailoverRetries bounds reactive failover retry attempts per statement.
	// Defaults to 1 when DisableFailoverRetry is false.
	MaxFailoverRetries int

	// DisableReadRetry disables retrying an idempotent SELECT once on another
	// healthy Slave (or fallback Master) when a transport error occurs on a Slave.
	// By default (false), read retry is enabled.
	DisableReadRetry bool

	// MaxReplicationLag sets the maximum tolerated replica lag before temporarily
	// evicting a Slave from read rotation. Zero disables lag eviction.
	MaxReplicationLag time.Duration

	// CircuitBreakerThreshold is the number of consecutive infrastructure failures
	// before a node enters passive cooldown. Defaults to 3.
	CircuitBreakerThreshold uint64

	// CircuitBreakerCooldown is how long a tripped node is skipped on the hot path.
	// Defaults to 5s.
	CircuitBreakerCooldown time.Duration

	// CloseExternalPools controls whether Router.Close also closes pools supplied
	// via NodeConfig.DB. Defaults to false (caller retains ownership).
	CloseExternalPools bool

	// Pool sets default connection pool limits for DSN-created pools and outer
	// OpenDB synchronization.
	Pool PoolConfig

	// Hooks registers optional observability callbacks.
	Hooks Hooks

	// Internal option targets populated via Functional Options.
	balancer               Balancer
	detector               RoleDetector
	healthCheckIntervalSet bool
}

// DefaultConfig returns a Config pre-populated with recommended production defaults.
func DefaultConfig() Config {
	return Config{
		ShardStrategy:               ShardStrategyModulo,
		HealthCheckInterval:         DefaultHealthCheckInterval,
		HealthCheckTimeout:          DefaultHealthCheckTimeout,
		HealthCheckFailureThreshold: DefaultHealthCheckFailureThreshold,
		DisableReadFallback:         false,
		IncludeMasterInReads:        false,
		DisableFailoverRetry:        false,
		MaxFailoverRetries:          DefaultMaxFailoverRetries,
		DisableReadRetry:            false,
		CircuitBreakerThreshold:     DefaultCircuitBreakerThreshold,
		CircuitBreakerCooldown:      DefaultCircuitBreakerCooldown,
		CloseExternalPools:          false,
	}
}

// Validate checks Config for structural and value errors, returning a wrapped
// ErrInvalidConfig on failure.
func (c Config) Validate() error {
	if len(c.Shards) == 0 {
		return fmt.Errorf("%w: at least one shard is required", ErrInvalidConfig)
	}
	if !c.ShardStrategy.isValid() {
		return fmt.Errorf("%w: unknown ShardStrategy %d", ErrInvalidConfig, c.ShardStrategy)
	}
	if c.HealthCheckInterval < 0 {
		return fmt.Errorf("%w: HealthCheckInterval must be non-negative", ErrInvalidConfig)
	}
	if c.HealthCheckTimeout < 0 {
		return fmt.Errorf("%w: HealthCheckTimeout must be non-negative", ErrInvalidConfig)
	}
	if c.HealthCheckFailureThreshold < 0 {
		return fmt.Errorf("%w: HealthCheckFailureThreshold must be non-negative", ErrInvalidConfig)
	}
	if c.MaxReplicationLag < 0 {
		return fmt.Errorf("%w: MaxReplicationLag must be non-negative", ErrInvalidConfig)
	}
	if c.CircuitBreakerCooldown < 0 {
		return fmt.Errorf("%w: CircuitBreakerCooldown must be non-negative", ErrInvalidConfig)
	}
	if c.MaxFailoverRetries < 0 {
		return fmt.Errorf("%w: MaxFailoverRetries must be non-negative", ErrInvalidConfig)
	}
	if err := validatePoolConfig(c.Pool, "Config.Pool"); err != nil {
		return err
	}

	hasExplicitIDs := false
	for _, shard := range c.Shards {
		if shard.ID < 0 {
			return fmt.Errorf("%w: shard ID %d must be non-negative", ErrInvalidConfig, shard.ID)
		}
		if shard.ID != 0 {
			hasExplicitIDs = true
		}
	}

	var seenIDs map[int]struct{}
	if hasExplicitIDs {
		seenIDs = make(map[int]struct{}, len(c.Shards))
	}

	for sIdx, shard := range c.Shards {
		if hasExplicitIDs {
			if _, dup := seenIDs[shard.ID]; dup {
				return fmt.Errorf("%w: duplicate shard ID %d", ErrInvalidConfig, shard.ID)
			}
			seenIDs[shard.ID] = struct{}{}
		}
		if len(shard.Nodes) == 0 {
			return fmt.Errorf("%w: shard %d must have at least one node", ErrInvalidConfig, sIdx)
		}
		for nIdx, node := range shard.Nodes {
			if !node.Role.isValid() {
				return fmt.Errorf("%w: shard %d node %d has unknown Role %d", ErrInvalidConfig, sIdx, nIdx, node.Role)
			}
			hasDSN := strings.TrimSpace(node.DSN) != ""
			hasDB := node.DB != nil
			if !hasDSN && !hasDB {
				return fmt.Errorf("%w: shard %d node %d must specify either DSN or DB", ErrInvalidConfig, sIdx, nIdx)
			}
			if hasDSN && hasDB {
				return fmt.Errorf("%w: shard %d node %d cannot specify both DSN and DB", ErrInvalidConfig, sIdx, nIdx)
			}
			if hasDSN {
				drv := node.DriverName
				if drv == "" {
					drv = c.DriverName
				}
				if strings.TrimSpace(drv) == "" {
					return fmt.Errorf("%w: shard %d node %d requires DriverName when using DSN", ErrInvalidConfig, sIdx, nIdx)
				}
			}
			if node.Weight < 0 || node.Weight > MaxNodeWeight {
				return fmt.Errorf("%w: shard %d node %d Weight must be in [0, %d]", ErrInvalidConfig, sIdx, nIdx, MaxNodeWeight)
			}
			if node.Pool != nil {
				if err := validatePoolConfig(*node.Pool, fmt.Sprintf("shard %d node %d Pool", sIdx, nIdx)); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

func validatePoolConfig(p PoolConfig, label string) error {
	if p.MaxOpenConns < 0 {
		return fmt.Errorf("%w: %s.MaxOpenConns must be non-negative", ErrInvalidConfig, label)
	}
	if p.MaxIdleConns < 0 {
		return fmt.Errorf("%w: %s.MaxIdleConns must be non-negative", ErrInvalidConfig, label)
	}
	if p.ConnMaxLifetime < 0 {
		return fmt.Errorf("%w: %s.ConnMaxLifetime must be non-negative", ErrInvalidConfig, label)
	}
	if p.ConnMaxIdleTime < 0 {
		return fmt.Errorf("%w: %s.ConnMaxIdleTime must be non-negative", ErrInvalidConfig, label)
	}
	return nil
}

// validateStaticTopology rejects multi-node non-MultiPrimary shards with 0 or >1
// RoleMaster when no dynamic RoleDetector is configured.
func (c Config) validateStaticTopology() error {
	if !isStaticDetector(c.detector) || c.MultiPrimary {
		return nil
	}
	for sIdx, shard := range c.Shards {
		if len(shard.Nodes) <= 1 {
			continue
		}
		masters := 0
		for _, node := range shard.Nodes {
			if node.Role == RoleMaster {
				masters++
			}
		}
		if masters == 0 {
			return fmt.Errorf("%w: shard %d must define one RoleMaster node in static mode", ErrInvalidConfig, sIdx)
		}
		if masters > 1 {
			return fmt.Errorf("%w: shard %d defines %d RoleMaster nodes in static mode (use MultiPrimary or a dynamic RoleDetector)", ErrInvalidConfig, sIdx, masters)
		}
	}
	return nil
}

// withDefaults returns a copy of Config with omitted operational defaults filled in.
func (c Config) withDefaults() Config {
	if c.HealthCheckTimeout == 0 {
		c.HealthCheckTimeout = DefaultHealthCheckTimeout
	}
	if c.HealthCheckFailureThreshold == 0 {
		c.HealthCheckFailureThreshold = DefaultHealthCheckFailureThreshold
	}
	if c.HealthCheckInterval == 0 && !c.healthCheckIntervalSet && c.detector != nil {
		c.HealthCheckInterval = DefaultHealthCheckInterval
	}
	if !c.DisableFailoverRetry && c.MaxFailoverRetries == 0 {
		c.MaxFailoverRetries = DefaultMaxFailoverRetries
	}
	if c.CircuitBreakerThreshold == 0 {
		c.CircuitBreakerThreshold = DefaultCircuitBreakerThreshold
	}
	if c.CircuitBreakerCooldown == 0 {
		c.CircuitBreakerCooldown = DefaultCircuitBreakerCooldown
	}
	return c
}
