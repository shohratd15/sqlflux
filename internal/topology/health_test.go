package topology

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type funcDetector struct {
	roleFn func(context.Context, *sql.DB) (Role, error)
	lagFn  func(context.Context, *sql.DB) (time.Duration, error)
}

func (d funcDetector) DetectRole(ctx context.Context, db *sql.DB) (Role, error) {
	if d.roleFn == nil {
		return RoleUnknown, nil
	}
	return d.roleFn(ctx, db)
}

func (d funcDetector) ReplicationLag(ctx context.Context, db *sql.DB) (time.Duration, error) {
	if d.lagFn == nil {
		return 0, nil
	}
	return d.lagFn(ctx, db)
}

func TestHealthChecker(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "singleflight probe is isolated from a short-deadline caller context",
			run: func(t *testing.T) {
				m := &Node{Label: "m", InitialRole: RoleMaster, DB: &sql.DB{}}
				s := &Node{Label: "s", InitialRole: RoleSlave, DB: &sql.DB{}}
				c := NewCluster(ClusterOptions{Nodes: []*Node{m, s}})

				started := make(chan struct{})
				release := make(chan struct{})
				var startOnce sync.Once

				hc := NewHealthChecker(HealthCheckerConfig{
					BaseCtx: context.Background(),
					Detector: funcDetector{
						roleFn: func(ctx context.Context, db *sql.DB) (Role, error) {
							startOnce.Do(func() { close(started) })
							select {
							case <-release:
								if db == m.DB {
									return RoleMaster, nil
								}
								return RoleSlave, nil
							case <-ctx.Done():
								return RoleUnknown, ctx.Err()
							}
						},
					},
					Timeout: time.Second,
				})

				shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
				defer cancel()

				errACh := make(chan error, 1)
				go func() {
					errACh <- hc.ProbeCluster(shortCtx, c)
				}()

				// Wait until caller A's singleflight probe is actively in-flight.
				<-started

				errBCh := make(chan error, 1)
				go func() {
					errBCh <- hc.ProbeCluster(context.Background(), c)
				}()

				// Caller A must time out while the shared probe is still blocked on release.
				errA := <-errACh
				if !errors.Is(errA, context.DeadlineExceeded) {
					close(release)
					t.Fatalf("short-deadline caller errA = %v, want DeadlineExceeded", errA)
				}

				// Now unblock the shared probe; caller B must succeed without being poisoned.
				close(release)
				errB := <-errBCh
				if errB != nil {
					t.Fatalf("healthy caller errB = %v, want nil (must not be poisoned by caller A)", errB)
				}
				got, err := c.PickMaster()
				if err != nil || got != m {
					t.Fatalf("PickMaster() after probe = (%v, %v), want m", got, err)
				}
			},
		},
		{
			name: "two-tick failover (m1 -> nil -> m2) fires OnFailover and OnFailoverEvent",
			run: func(t *testing.T) {
				m1 := &Node{Label: "m1", InitialRole: RoleMaster, DB: &sql.DB{}}
				m2 := &Node{Label: "m2", InitialRole: RoleSlave, DB: &sql.DB{}}
				c := NewCluster(ClusterOptions{Nodes: []*Node{m1, m2}})

				var step atomic.Int32
				var failovers atomic.Int64
				var newMasterLabel atomic.Value

				hc := NewHealthChecker(HealthCheckerConfig{
					BaseCtx: context.Background(),
					Detector: funcDetector{
						roleFn: func(_ context.Context, db *sql.DB) (Role, error) {
							if step.Load() == 1 {
								// Tick 1: m1 crashed, m2 still slave (Patroni promoting).
								if db == m1.DB {
									return RoleUnknown, errors.New("connection refused")
								}
								return RoleSlave, nil
							}
							// Tick 2: m2 promoted to Master.
							if db == m2.DB {
								return RoleMaster, nil
							}
							return RoleUnknown, errors.New("connection refused")
						},
					},
					Hooks: HealthHooks{
						OnFailoverEvent: func() { failovers.Add(1) },
						OnFailover:      func(_ int, label string) { newMasterLabel.Store(label) },
					},
				})

				step.Store(1)
				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("tick 1 probe failed: %v", err)
				}
				if _, err := c.PickMaster(); !errors.Is(err, ErrNoMaster) {
					t.Fatalf("tick 1 PickMaster = %v, want ErrNoMaster", err)
				}

				step.Store(2)
				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("tick 2 probe failed: %v", err)
				}
				if failovers.Load() != 1 {
					t.Fatalf("FailoverEvents = %d, want 1 across 2-tick failover", failovers.Load())
				}
				if got, _ := newMasterLabel.Load().(string); got != "m2" {
					t.Fatalf("OnFailover newMaster = %q, want m2", got)
				}
			},
		},
		{
			name: "lag probe error evicts unverified replica and reports OnHealthError",
			run: func(t *testing.T) {
				m := &Node{Label: "m", InitialRole: RoleMaster, DB: &sql.DB{}}
				s := &Node{Label: "s", InitialRole: RoleSlave, DB: &sql.DB{}}
				c := NewCluster(ClusterOptions{Nodes: []*Node{m, s}})

				var lagEvictions atomic.Int64
				var healthErrs atomic.Int64

				hc := NewHealthChecker(HealthCheckerConfig{
					BaseCtx:           context.Background(),
					MaxReplicationLag: 500 * time.Millisecond,
					Detector: funcDetector{
						roleFn: func(_ context.Context, db *sql.DB) (Role, error) {
							if db == m.DB {
								return RoleMaster, nil
							}
							return RoleSlave, nil
						},
						lagFn: func(_ context.Context, _ *sql.DB) (time.Duration, error) {
							return 0, errors.New("lag probe timeout")
						},
					},
					Hooks: HealthHooks{
						OnLagEviction: func() { lagEvictions.Add(1) },
						OnHealthError: func(_ int, err error) {
							if err != nil && strings.Contains(err.Error(), "lag probe") {
								healthErrs.Add(1)
							}
						},
					},
				})

				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("ProbeCluster failed: %v", err)
				}
				if len(c.Snapshot().Slaves) != 0 {
					t.Fatalf("expected slave evicted on lag probe error, got %d slaves", len(c.Snapshot().Slaves))
				}
				if lagEvictions.Load() != 1 || healthErrs.Load() != 1 {
					t.Fatalf("got lagEvictions=%d healthErrs=%d, want 1, 1", lagEvictions.Load(), healthErrs.Load())
				}
			},
		},
		{
			name: "hook panic is recovered and reported to OnHealthError",
			run: func(t *testing.T) {
				m := &Node{Label: "m", InitialRole: RoleSlave, DB: &sql.DB{}}
				s := &Node{Label: "s", InitialRole: RoleMaster, DB: &sql.DB{}}
				c := NewCluster(ClusterOptions{Nodes: []*Node{m, s}})

				var panicReported atomic.Int64
				hc := NewHealthChecker(HealthCheckerConfig{
					BaseCtx: context.Background(),
					Detector: funcDetector{
						roleFn: func(context.Context, *sql.DB) (Role, error) { return RoleMaster, nil },
					},
					Hooks: HealthHooks{
						OnRoleChange: func(int, string, Role, Role) { panic("user hook crash") },
						OnHealthError: func(_ int, err error) {
							if err != nil && strings.Contains(err.Error(), "hook panic") {
								panicReported.Add(1)
							}
						},
					},
				})

				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("ProbeCluster failed: %v", err)
				}
				if panicReported.Load() != 1 {
					t.Fatalf("expected hook panic reported to OnHealthError, got %d", panicReported.Load())
				}
			},
		},
		{
			name: "background Start reports total outage errors and exits cleanly on cancel",
			run: func(t *testing.T) {
				m := &Node{Label: "m", InitialRole: RoleMaster, DB: &sql.DB{}}
				c := NewCluster(ClusterOptions{Nodes: []*Node{m}})

				var healthErrs atomic.Int64
				ctx, cancel := context.WithCancel(context.Background())
				hc := NewHealthChecker(HealthCheckerConfig{
					BaseCtx:  ctx,
					Interval: 15 * time.Millisecond,
					Detector: funcDetector{
						roleFn: func(context.Context, *sql.DB) (Role, error) {
							return RoleUnknown, errors.New("all down")
						},
					},
					Hooks: HealthHooks{
						OnHealthError: func(_ int, err error) {
							if errors.Is(err, ErrNoAvailableNodes) {
								healthErrs.Add(1)
							}
						},
					},
				})

				var wg sync.WaitGroup
				hc.Start(ctx, func() []*Cluster { return []*Cluster{c} }, &wg)

				deadline := time.Now().Add(400 * time.Millisecond)
				for time.Now().Before(deadline) && healthErrs.Load() == 0 {
					time.Sleep(10 * time.Millisecond)
				}
				cancel()
				wg.Wait()

				if healthErrs.Load() == 0 {
					t.Fatalf("expected background HealthChecker to report total outage to OnHealthError")
				}
			},
		},
		{
			name: "Shutdown awaits detached ProbeCluster goroutines and blocks new probes",
			run: func(t *testing.T) {
				m := &Node{Label: "m", InitialRole: RoleMaster, DB: &sql.DB{}}
				c := NewCluster(ClusterOptions{Nodes: []*Node{m}})

				probeStarted := make(chan struct{})
				var probeFinished atomic.Bool
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				hc := NewHealthChecker(HealthCheckerConfig{
					BaseCtx: ctx,
					Detector: funcDetector{
						roleFn: func(_ context.Context, _ *sql.DB) (Role, error) {
							close(probeStarted)
							time.Sleep(40 * time.Millisecond)
							probeFinished.Store(true)
							return RoleMaster, nil
						},
					},
					Timeout: time.Second,
				})

				// Caller has a very short deadline so ProbeCluster returns early while
				// the detached singleflight goroutine is still executing.
				callerCtx, callerCancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
				defer callerCancel()
				if err := hc.ProbeCluster(callerCtx, c); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("ProbeCluster(shortCtx) = %v, want DeadlineExceeded", err)
				}
				<-probeStarted

				cancel()
				hc.Shutdown()
				if !probeFinished.Load() {
					t.Fatalf("Shutdown() returned before detached ProbeCluster goroutine finished")
				}

				// Further probes after Shutdown must be rejected immediately.
				if err := hc.ProbeCluster(context.Background(), c); err == nil {
					t.Fatalf("expected ProbeCluster after Shutdown to return error")
				}
			},
		},
		{
			name: "MultiPrimary returns ErrNoAvailableNodes when all peers exceed MaxReplicationLag",
			run: func(t *testing.T) {
				p1 := &Node{Label: "p1", InitialRole: RoleMaster, DB: &sql.DB{}}
				p2 := &Node{Label: "p2", InitialRole: RoleMaster, DB: &sql.DB{}}
				c := NewCluster(ClusterOptions{Nodes: []*Node{p1, p2}, MultiPrimary: true})

				hc := NewHealthChecker(HealthCheckerConfig{
					BaseCtx:           context.Background(),
					MaxReplicationLag: 100 * time.Millisecond,
					Detector: funcDetector{
						roleFn: func(context.Context, *sql.DB) (Role, error) { return RoleMaster, nil },
						lagFn:  func(context.Context, *sql.DB) (time.Duration, error) { return 2 * time.Second, nil },
					},
				})

				if err := hc.ProbeCluster(context.Background(), c); !errors.Is(err, ErrNoAvailableNodes) {
					t.Fatalf("ProbeCluster(all lagged MultiPrimary) = %v, want ErrNoAvailableNodes", err)
				}
				if len(c.Snapshot().Slaves) != 0 {
					t.Fatalf("expected 0 healthy peers in snapshot, got %d", len(c.Snapshot().Slaves))
				}
			},
		},
		{
			name: "node retains last known role across transient failures below FailureThreshold and evicts on Nth failure",
			run: func(t *testing.T) {
				m := &Node{Label: "m", InitialRole: RoleMaster, DB: &sql.DB{}}
				s := &Node{Label: "s", InitialRole: RoleSlave, DB: &sql.DB{}}
				c := NewCluster(ClusterOptions{Nodes: []*Node{m, s}})

				var mDown atomic.Bool
				var roleChanges atomic.Int64
				hc := NewHealthChecker(HealthCheckerConfig{
					BaseCtx: context.Background(),
					Detector: funcDetector{
						roleFn: func(_ context.Context, db *sql.DB) (Role, error) {
							if db == m.DB {
								if mDown.Load() {
									return RoleUnknown, errors.New("probe timeout")
								}
								return RoleMaster, nil
							}
							return RoleSlave, nil
						},
					},
					Hooks: HealthHooks{
						OnRoleChange: func(int, string, Role, Role) { roleChanges.Add(1) },
					},
				})

				// Initial healthy probe confirms both nodes.
				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("initial probe failed: %v", err)
				}

				// Failures #1 and #2 retain m as Master without firing OnRoleChange.
				mDown.Store(true)
				for i := 1; i <= 2; i++ {
					if err := hc.ProbeCluster(context.Background(), c); err != nil {
						t.Fatalf("transient failure %d returned err = %v, want nil", i, err)
					}
					if got, err := c.PickMaster(); err != nil || got != m {
						t.Fatalf("after failure %d PickMaster() = (%v, %v), want m retained", i, got, err)
					}
					if roleChanges.Load() != 0 {
						t.Fatalf("unexpected OnRoleChange on transient failure %d", i)
					}
				}

				// Recovery resets consecutive failure counter: 2 more failures must still retain m.
				mDown.Store(false)
				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("recovery probe failed: %v", err)
				}
				mDown.Store(true)
				for i := 1; i <= 2; i++ {
					if err := hc.ProbeCluster(context.Background(), c); err != nil {
						t.Fatalf("post-recovery failure %d returned err = %v", i, err)
					}
					if got, err := c.PickMaster(); err != nil || got != m {
						t.Fatalf("after post-recovery failure %d PickMaster() = (%v, %v), want m retained", i, got, err)
					}
				}

				// Failure #3 hits default threshold (3) -> evicts m and fires OnRoleChange.
				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("failure 3 probe failed (slave still up): %v", err)
				}
				if _, err := c.PickMaster(); !errors.Is(err, ErrNoMaster) {
					t.Fatalf("after 3rd failure PickMaster() = %v, want ErrNoMaster", err)
				}
				if roleChanges.Load() != 1 {
					t.Fatalf("OnRoleChange count = %d, want 1", roleChanges.Load())
				}
			},
		},
		{
			name: "unreachable old master is immediately evicted when another node is confirmed Master (no false SplitBrain)",
			run: func(t *testing.T) {
				m1 := &Node{Label: "m1", InitialRole: RoleMaster, DB: &sql.DB{}}
				m2 := &Node{Label: "m2", InitialRole: RoleSlave, DB: &sql.DB{}}
				c := NewCluster(ClusterOptions{Nodes: []*Node{m1, m2}})

				var crashed atomic.Bool
				var splitBrains, failovers atomic.Int64
				hc := NewHealthChecker(HealthCheckerConfig{
					BaseCtx: context.Background(),
					Detector: funcDetector{
						roleFn: func(_ context.Context, db *sql.DB) (Role, error) {
							if !crashed.Load() {
								if db == m1.DB {
									return RoleMaster, nil
								}
								return RoleSlave, nil
							}
							if db == m1.DB {
								return RoleUnknown, errors.New("connection refused")
							}
							return RoleMaster, nil
						},
					},
					Hooks: HealthHooks{
						OnSplitBrain:    func(int, []string) { splitBrains.Add(1) },
						OnFailoverEvent: func() { failovers.Add(1) },
					},
				})

				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("initial probe failed: %v", err)
				}

				// Hard crash m1 + promote m2 on single tick -> must failover immediately with zero SplitBrain.
				crashed.Store(true)
				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("failover probe failed: %v", err)
				}
				if got, err := c.PickMaster(); err != nil || got != m2 {
					t.Fatalf("PickMaster() = (%v, %v), want m2", got, err)
				}
				if splitBrains.Load() != 0 {
					t.Fatalf("false SplitBrain triggered on hard primary crash")
				}
				if failovers.Load() != 1 {
					t.Fatalf("FailoverEvents = %d, want 1", failovers.Load())
				}
			},
		},
		{
			name: "lag-evicted slave stays excluded if it becomes unreachable during retention window",
			run: func(t *testing.T) {
				m := &Node{Label: "m", InitialRole: RoleMaster, DB: &sql.DB{}}
				s := &Node{Label: "s", InitialRole: RoleSlave, DB: &sql.DB{}}
				c := NewCluster(ClusterOptions{Nodes: []*Node{m, s}})

				var sDown atomic.Bool
				hc := NewHealthChecker(HealthCheckerConfig{
					BaseCtx:           context.Background(),
					MaxReplicationLag: 100 * time.Millisecond,
					Detector: funcDetector{
						roleFn: func(_ context.Context, db *sql.DB) (Role, error) {
							if db == m.DB {
								return RoleMaster, nil
							}
							if sDown.Load() {
								return RoleUnknown, errors.New("timeout")
							}
							return RoleSlave, nil
						},
						lagFn: func(context.Context, *sql.DB) (time.Duration, error) {
							return 2 * time.Second, nil
						},
					},
				})

				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("probe 1 failed: %v", err)
				}
				if len(c.Snapshot().Slaves) != 0 {
					t.Fatalf("expected lagging slave evicted")
				}

				// Slave goes unreachable (failure #1 < 3) -> MUST NOT re-enter read rotation!
				sDown.Store(true)
				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("probe 2 failed: %v", err)
				}
				if len(c.Snapshot().Slaves) != 0 {
					t.Fatalf("lag-evicted slave re-entered rotation after becoming unreachable")
				}
			},
		},
		{
			name: "OnLagEviction and OnSplitBrain are edge-triggered on state transitions",
			run: func(t *testing.T) {
				m1 := &Node{Label: "m1", InitialRole: RoleMaster, DB: &sql.DB{}}
				m2 := &Node{Label: "m2", InitialRole: RoleSlave, DB: &sql.DB{}}
				c := NewCluster(ClusterOptions{Nodes: []*Node{m1, m2}})

				var m2Master atomic.Bool
				var lagNs atomic.Int64
				var lagEvictions, splitBrains atomic.Int64

				hc := NewHealthChecker(HealthCheckerConfig{
					BaseCtx:           context.Background(),
					MaxReplicationLag: 100 * time.Millisecond,
					Detector: funcDetector{
						roleFn: func(_ context.Context, db *sql.DB) (Role, error) {
							if db == m1.DB || m2Master.Load() {
								return RoleMaster, nil
							}
							return RoleSlave, nil
						},
						lagFn: func(context.Context, *sql.DB) (time.Duration, error) {
							return time.Duration(lagNs.Load()), nil
						},
					},
					Hooks: HealthHooks{
						OnLagEviction: func() { lagEvictions.Add(1) },
						OnSplitBrain:  func(int, []string) { splitBrains.Add(1) },
					},
				})

				// Persistent lag across 3 ticks -> OnLagEviction fires ONCE.
				lagNs.Store(int64(time.Second))
				for range 3 {
					if err := hc.ProbeCluster(context.Background(), c); err != nil {
						t.Fatalf("lag probe failed: %v", err)
					}
				}
				if got := lagEvictions.Load(); got != 1 {
					t.Fatalf("LagEvictions across 3 lagged ticks = %d, want 1", got)
				}

				// Recover then lag again -> OnLagEviction fires a SECOND time.
				lagNs.Store(int64(10 * time.Millisecond))
				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("recovery probe failed: %v", err)
				}
				lagNs.Store(int64(time.Second))
				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("second lag probe failed: %v", err)
				}
				if got := lagEvictions.Load(); got != 2 {
					t.Fatalf("LagEvictions after recovery + re-lag = %d, want 2", got)
				}

				// Persistent Split-Brain across 3 ticks -> OnSplitBrain fires ONCE.
				m2Master.Store(true)
				for range 3 {
					if err := hc.ProbeCluster(context.Background(), c); err != nil {
						t.Fatalf("split-brain probe failed: %v", err)
					}
				}
				if got := splitBrains.Load(); got != 1 {
					t.Fatalf("OnSplitBrain across 3 split-brain ticks = %d, want 1", got)
				}

				// Resolve then re-enter Split-Brain -> OnSplitBrain fires a SECOND time.
				m2Master.Store(false)
				lagNs.Store(0)
				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("split-brain resolve probe failed: %v", err)
				}
				m2Master.Store(true)
				if err := hc.ProbeCluster(context.Background(), c); err != nil {
					t.Fatalf("second split-brain probe failed: %v", err)
				}
				if got := splitBrains.Load(); got != 2 {
					t.Fatalf("OnSplitBrain after resolve + re-enter = %d, want 2", got)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.run(t)
		})
	}
}
