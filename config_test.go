package sqlflux

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
	"time"
)

type stubDetector struct{}

func (stubDetector) DetectRole(context.Context, *sql.DB) (NodeRole, error) {
	return RoleMaster, nil
}

func (stubDetector) ReplicationLag(context.Context, *sql.DB) (time.Duration, error) {
	return 0, nil
}

func TestEnumString(t *testing.T) {
	t.Parallel()

	roleTests := []struct {
		name string
		role NodeRole
		want string
	}{
		{name: "unknown", role: RoleUnknown, want: "unknown"},
		{name: "master", role: RoleMaster, want: "master"},
		{name: "slave", role: RoleSlave, want: "slave"},
		{name: "out of range", role: NodeRole(99), want: "unknown"},
	}

	for _, tc := range roleTests {
		t.Run("NodeRole/"+tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.role.String(); got != tc.want {
				t.Fatalf("NodeRole(%d).String() = %q, want %q", tc.role, got, tc.want)
			}
		})
	}

	strategyTests := []struct {
		name     string
		strategy ShardStrategy
		want     string
	}{
		{name: "modulo", strategy: ShardStrategyModulo, want: "modulo"},
		{name: "consistent hash", strategy: ShardStrategyConsistentHash, want: "consistent_hash"},
		{name: "out of range", strategy: ShardStrategy(7), want: "unknown"},
	}

	for _, tc := range strategyTests {
		t.Run("ShardStrategy/"+tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.strategy.String(); got != tc.want {
				t.Fatalf("ShardStrategy(%d).String() = %q, want %q", tc.strategy, got, tc.want)
			}
		})
	}
}

func TestConfigValidate(t *testing.T) {
	t.Parallel()

	dummyDB := &sql.DB{}

	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{
			name:    "empty shards",
			cfg:     Config{DriverName: "pgx"},
			wantErr: true,
		},
		{
			name: "unknown shard strategy",
			cfg: Config{
				DriverName:    "pgx",
				ShardStrategy: ShardStrategy(7),
				Shards:        []ShardConfig{{Nodes: []NodeConfig{{DSN: "dsn"}}}},
			},
			wantErr: true,
		},
		{
			name: "shard with empty nodes",
			cfg: Config{
				DriverName: "pgx",
				Shards:     []ShardConfig{{}},
			},
			wantErr: true,
		},
		{
			name: "negative shard ID",
			cfg: Config{
				DriverName: "pgx",
				Shards:     []ShardConfig{{ID: -1, Nodes: []NodeConfig{{DSN: "dsn"}}}},
			},
			wantErr: true,
		},
		{
			name: "duplicate explicit shard IDs",
			cfg: Config{
				DriverName: "pgx",
				Shards: []ShardConfig{
					{ID: 1, Nodes: []NodeConfig{{DSN: "dsn1"}}},
					{ID: 1, Nodes: []NodeConfig{{DSN: "dsn2"}}},
				},
			},
			wantErr: true,
		},
		{
			name: "unknown node role",
			cfg: Config{
				DriverName: "pgx",
				Shards:     []ShardConfig{{Nodes: []NodeConfig{{DSN: "dsn", Role: NodeRole(42)}}}},
			},
			wantErr: true,
		},
		{
			name: "node with neither DSN nor DB",
			cfg: Config{
				DriverName: "pgx",
				Shards:     []ShardConfig{{Nodes: []NodeConfig{{}}}},
			},
			wantErr: true,
		},
		{
			name: "node with both DSN and DB",
			cfg: Config{
				DriverName: "pgx",
				Shards: []ShardConfig{{
					Nodes: []NodeConfig{{DSN: "postgres://localhost/db", DB: dummyDB}},
				}},
			},
			wantErr: true,
		},
		{
			name: "DSN without driver name",
			cfg: Config{
				Shards: []ShardConfig{{
					Nodes: []NodeConfig{{DSN: "postgres://localhost/db"}},
				}},
			},
			wantErr: true,
		},
		{
			name: "negative health check interval",
			cfg: Config{
				DriverName:          "pgx",
				HealthCheckInterval: -time.Second,
				Shards:              []ShardConfig{{Nodes: []NodeConfig{{DSN: "dsn"}}}},
			},
			wantErr: true,
		},
		{
			name: "negative health check timeout",
			cfg: Config{
				DriverName:         "pgx",
				HealthCheckTimeout: -time.Second,
				Shards:             []ShardConfig{{Nodes: []NodeConfig{{DSN: "dsn"}}}},
			},
			wantErr: true,
		},
		{
			name: "negative health check failure threshold",
			cfg: Config{
				DriverName:                  "pgx",
				HealthCheckFailureThreshold: -1,
				Shards:                      []ShardConfig{{Nodes: []NodeConfig{{DSN: "dsn"}}}},
			},
			wantErr: true,
		},
		{
			name: "negative max replication lag",
			cfg: Config{
				DriverName:        "pgx",
				MaxReplicationLag: -time.Millisecond,
				Shards:            []ShardConfig{{Nodes: []NodeConfig{{DSN: "dsn"}}}},
			},
			wantErr: true,
		},
		{
			name: "negative circuit breaker cooldown",
			cfg: Config{
				DriverName:             "pgx",
				CircuitBreakerCooldown: -time.Second,
				Shards:                 []ShardConfig{{Nodes: []NodeConfig{{DSN: "dsn"}}}},
			},
			wantErr: true,
		},
		{
			name: "negative max failover retries",
			cfg: Config{
				DriverName:         "pgx",
				MaxFailoverRetries: -1,
				Shards:             []ShardConfig{{Nodes: []NodeConfig{{DSN: "dsn"}}}},
			},
			wantErr: true,
		},
		{
			name: "negative node weight",
			cfg: Config{
				DriverName: "pgx",
				Shards:     []ShardConfig{{Nodes: []NodeConfig{{DSN: "dsn", Weight: -1}}}},
			},
			wantErr: true,
		},
		{
			name: "node weight exceeds MaxNodeWeight",
			cfg: Config{
				DriverName: "pgx",
				Shards:     []ShardConfig{{Nodes: []NodeConfig{{DSN: "dsn", Weight: MaxNodeWeight + 1}}}},
			},
			wantErr: true,
		},
		{
			name: "negative pool max open conns",
			cfg: Config{
				DriverName: "pgx",
				Pool:       PoolConfig{MaxOpenConns: -5},
				Shards:     []ShardConfig{{Nodes: []NodeConfig{{DSN: "dsn"}}}},
			},
			wantErr: true,
		},
		{
			name: "negative per-node pool max idle conns",
			cfg: Config{
				DriverName: "pgx",
				Shards: []ShardConfig{{
					Nodes: []NodeConfig{{DSN: "dsn", Pool: &PoolConfig{MaxIdleConns: -1}}},
				}},
			},
			wantErr: true,
		},
		{
			name: "valid DSN config",
			cfg: Config{
				DriverName: "pgx",
				Shards:     []ShardConfig{{Nodes: []NodeConfig{{DSN: "postgres://localhost/db", Weight: 2}}}},
			},
			wantErr: false,
		},
		{
			name: "valid multi-shard positional zero IDs",
			cfg: Config{
				DriverName: "pgx",
				Shards: []ShardConfig{
					{Nodes: []NodeConfig{{DSN: "dsn1"}}},
					{Nodes: []NodeConfig{{DSN: "dsn2"}}},
				},
			},
			wantErr: false,
		},
		{
			name: "valid multi-shard explicit unique IDs",
			cfg: Config{
				DriverName: "pgx",
				Shards: []ShardConfig{
					{ID: 10, Nodes: []NodeConfig{{DSN: "dsn1"}}},
					{ID: 20, Nodes: []NodeConfig{{DSN: "dsn2"}}},
				},
			},
			wantErr: false,
		},
		{
			name: "valid external DB config without DriverName",
			cfg: Config{
				Shards: []ShardConfig{{Nodes: []NodeConfig{{DB: dummyDB, Role: RoleMaster}}}},
			},
			wantErr: false,
		},
		{
			name: "valid per-node DriverName override",
			cfg: Config{
				Shards: []ShardConfig{{Nodes: []NodeConfig{{DSN: "clickhouse://host/db", DriverName: "clickhouse"}}}},
			},
			wantErr: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := tc.cfg.Validate()
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("expected ErrInvalidConfig, got %v", err)
				}
			} else if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestConfigDefaultsAndOptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		base      Config
		opts      []Option
		wantCheck func(t *testing.T, got Config)
	}{
		{
			name: "zero value config has safe production defaults",
			base: Config{},
			wantCheck: func(t *testing.T, got Config) {
				if got.DisableReadFallback || got.DisableFailoverRetry || got.DisableReadRetry {
					t.Fatalf("zero Config must enable fallback and retries by default: %+v", got)
				}
				if got.MaxFailoverRetries != DefaultMaxFailoverRetries {
					t.Fatalf("MaxFailoverRetries = %d, want %d", got.MaxFailoverRetries, DefaultMaxFailoverRetries)
				}
				if got.HealthCheckTimeout != DefaultHealthCheckTimeout {
					t.Fatalf("HealthCheckTimeout = %v, want %v", got.HealthCheckTimeout, DefaultHealthCheckTimeout)
				}
				if got.HealthCheckFailureThreshold != DefaultHealthCheckFailureThreshold {
					t.Fatalf("HealthCheckFailureThreshold = %d, want %d", got.HealthCheckFailureThreshold, DefaultHealthCheckFailureThreshold)
				}
				if got.CircuitBreakerThreshold != DefaultCircuitBreakerThreshold {
					t.Fatalf("CircuitBreakerThreshold = %d, want %d", got.CircuitBreakerThreshold, DefaultCircuitBreakerThreshold)
				}
				if got.CircuitBreakerCooldown != DefaultCircuitBreakerCooldown {
					t.Fatalf("CircuitBreakerCooldown = %v, want %v", got.CircuitBreakerCooldown, DefaultCircuitBreakerCooldown)
				}
				if got.balancer != nil {
					t.Fatalf("expected omitted balancer to remain nil for per-shard RoundRobin instantiation")
				}
			},
		},
		{
			name: "detector sets default HealthCheckInterval when unset",
			base: Config{},
			opts: []Option{WithDetector(stubDetector{})},
			wantCheck: func(t *testing.T, got Config) {
				if got.HealthCheckInterval != DefaultHealthCheckInterval {
					t.Fatalf("HealthCheckInterval = %v, want %v", got.HealthCheckInterval, DefaultHealthCheckInterval)
				}
			},
		},
		{
			name: "explicit zero HealthCheckInterval overrides detector default",
			base: Config{},
			opts: []Option{WithDetector(stubDetector{}), WithHealthCheckInterval(0)},
			wantCheck: func(t *testing.T, got Config) {
				if got.HealthCheckInterval != 0 {
					t.Fatalf("HealthCheckInterval = %v, want 0", got.HealthCheckInterval)
				}
			},
		},
		{
			name: "DefaultConfig combined with functional options",
			base: DefaultConfig(),
			opts: []Option{
				WithBalancer(RandomBalancer()),
				WithShardStrategy(ShardStrategyConsistentHash),
				WithHealthCheckInterval(0),
				WithHealthCheckTimeout(500 * time.Millisecond),
				WithMaxReplicationLag(250 * time.Millisecond),
				WithReadFromMasterIfNoSlaves(false),
				WithIncludeMasterInReads(true),
				WithRetryOnFailover(false),
				WithRetryOnReadError(false),
				WithCloseExternalPools(true),
			},
			wantCheck: func(t *testing.T, got Config) {
				if got.ShardStrategy != ShardStrategyConsistentHash {
					t.Fatalf("ShardStrategy = %v, want consistent_hash", got.ShardStrategy)
				}
				if got.HealthCheckInterval != 0 {
					t.Fatalf("HealthCheckInterval = %v, want 0", got.HealthCheckInterval)
				}
				if got.HealthCheckTimeout != 500*time.Millisecond {
					t.Fatalf("HealthCheckTimeout = %v, want 500ms", got.HealthCheckTimeout)
				}
				if got.MaxReplicationLag != 250*time.Millisecond {
					t.Fatalf("MaxReplicationLag = %v, want 250ms", got.MaxReplicationLag)
				}
				if !got.DisableReadFallback || !got.DisableFailoverRetry || !got.DisableReadRetry {
					t.Fatalf("expected Disable* flags to be true via options")
				}
				if !got.IncludeMasterInReads || !got.CloseExternalPools {
					t.Fatalf("expected IncludeMasterInReads and CloseExternalPools to be true")
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := tc.base
			for _, opt := range tc.opts {
				opt(&cfg)
			}
			cfg = cfg.withDefaults()
			tc.wantCheck(t, cfg)
		})
	}
}

func TestAtomicMetricsSnapshot(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		setup        func(*atomicMetrics)
		activeMaster uint64
		activeSlave  uint64
		want         Stats
	}{
		{
			name:  "zero initial state",
			setup: func(*atomicMetrics) {},
			want:  Stats{},
		},
		{
			name: "accumulated control-plane and query counters",
			setup: func(m *atomicMetrics) {
				m.failoverEvents.Add(2)
				m.lagEvictions.Add(1)
				m.splitBrainErrors.Add(3)
				m.circuitBreakerTrips.Add(4)
			},
			activeMaster: 10,
			activeSlave:  25,
			want: Stats{
				MasterQueries:       10,
				SlaveQueries:        25,
				FailoverEvents:      2,
				LagEvictions:        1,
				SplitBrainErrors:    3,
				CircuitBreakerTrips: 4,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var m atomicMetrics
			tc.setup(&m)
			if got := m.snapshot(tc.activeMaster, tc.activeSlave); got != tc.want {
				t.Fatalf("snapshot() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestIsInfraError(t *testing.T) {
	t.Parallel()

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		name string
		ctx  context.Context
		err  error
		want bool
	}{
		{name: "nil error", ctx: context.Background(), err: nil, want: false},
		{name: "sql.ErrNoRows", ctx: context.Background(), err: sql.ErrNoRows, want: false},
		{name: "caller canceled ctx", ctx: canceledCtx, err: errors.New("connection reset"), want: false},
		{name: "user data containing 25006 must NOT match", ctx: context.Background(), err: errors.New(`duplicate key value "order-25006" violates unique constraint`), want: false},
		{name: "PG SQLSTATE 25006 matches", ctx: context.Background(), err: errors.New("ERROR: cannot execute INSERT (SQLSTATE 25006)"), want: true},
		{name: "PG read-only transaction matches", ctx: context.Background(), err: errors.New("cannot execute INSERT in a read-only transaction"), want: true},
		{name: "MySQL --read-only error 1290 matches", ctx: context.Background(), err: errors.New("Error 1290 (HY000): The MySQL server is running with the --read-only option"), want: true},
		{name: "connection refused matches", ctx: context.Background(), err: errors.New("dial tcp 127.0.0.1:5432: connect: connection refused"), want: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := isInfraError(tc.ctx, tc.err); got != tc.want {
				t.Fatalf("isInfraError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

type noopPoolConnector struct{}

func (noopPoolConnector) Connect(context.Context) (driver.Conn, error) {
	return nil, errors.New("unused")
}

func (noopPoolConnector) Driver() driver.Driver { return nil }

func TestApplyPoolConfigResetToUnlimited(t *testing.T) {
	t.Parallel()

	db := sql.OpenDB(noopPoolConnector{})
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close() failed: %v", err)
		}
	}()

	applyPoolConfig(db, PoolConfig{
		MaxOpenConns:    16,
		MaxIdleConns:    8,
		ConnMaxLifetime: 5 * time.Minute,
		ConnMaxIdleTime: time.Minute,
	}, false)
	if got := db.Stats().MaxOpenConnections; got != 16 {
		t.Fatalf("after initial apply MaxOpenConnections = %d, want 16", got)
	}

	// Reload with zero PoolConfig resets MaxOpenConns back to unlimited (0).
	applyPoolConfig(db, PoolConfig{}, true)
	if got := db.Stats().MaxOpenConnections; got != 0 {
		t.Fatalf("after reload reset MaxOpenConnections = %d, want 0 (unlimited)", got)
	}
}
