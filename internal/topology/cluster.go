package topology

import (
	"database/sql"
	"errors"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

// Default and maximum node weight bounds used for weighted balancing.
const (
	DefaultNodeWeight = 1
	MaxNodeWeight     = 100
)

// Sentinel errors returned by Cluster node selection.
var (
	ErrSplitBrain       = errors.New("topology: split-brain detected")
	ErrNoMaster         = errors.New("topology: no master available")
	ErrNoAvailableNodes = errors.New("topology: no available nodes")
)

// Role mirrors sqlflux.NodeRole inside internal/topology to avoid import cycles.
type Role int32

const (
	// RoleUnknown indicates an undiscovered or unreachable node.
	RoleUnknown Role = iota
	// RoleMaster indicates a primary read-write node.
	RoleMaster
	// RoleSlave indicates a read-only replica node.
	RoleSlave
)

// Balancer selects a target index in [0, n) from n available nodes.
// Implementations must be lock-free and safe for concurrent use.
type Balancer interface {
	Next(n int) int
}

// RoundRobin is a lock-free round-robin Balancer backed by atomic.Uint64.
type RoundRobin struct {
	counter atomic.Uint64
}

// NewRoundRobin returns a new RoundRobin balancer.
func NewRoundRobin() *RoundRobin {
	return &RoundRobin{}
}

// Next returns the next index in [0, n).
func (r *RoundRobin) Next(n int) int {
	if n <= 1 {
		return 0
	}
	return int((r.counter.Add(1) - 1) % uint64(n))
}

// Random is a lock-free random Balancer backed by math/rand/v2.
type Random struct{}

// NewRandom returns a new Random balancer.
func NewRandom() Random {
	return Random{}
}

// Next returns a uniformly distributed random index in [0, n).
func (Random) Next(n int) int {
	if n <= 1 {
		return 0
	}
	return rand.IntN(n)
}

// NodeCounters stores cache-line-padded per-node Master/Slave query counters so
// multi-core hot-path increments avoid false sharing and survive UpdateShards
// pool reuse without losing in-flight increments or double-counting in Stats().
type NodeCounters struct {
	_             [56]byte
	masterQueries atomic.Uint64
	_             [56]byte
	slaveQueries  atomic.Uint64
	_             [56]byte
}

// NewNodeCounters allocates a new cache-line-padded NodeCounters instance.
func NewNodeCounters() *NodeCounters {
	return &NodeCounters{}
}

// MasterQueries returns the total Master queries recorded in these counters.
func (nc *NodeCounters) MasterQueries() uint64 {
	if nc == nil {
		return 0
	}
	return nc.masterQueries.Load()
}

// SlaveQueries returns the total Slave queries recorded in these counters.
func (nc *NodeCounters) SlaveQueries() uint64 {
	if nc == nil {
		return 0
	}
	return nc.slaveQueries.Load()
}

// Node represents a physical database connection pool within a Cluster.
type Node struct {
	// Key is an internal pool identity key (used by UpdateShards to reuse existing pools).
	// It is never exposed in logs, hooks, or errors.
	Key string

	// Label is a credential-redacted identifier used in hooks and diagnostics.
	Label string

	// DB is the underlying physical *sql.DB pool.
	DB *sql.DB

	// Owned indicates whether sqlflux created this pool (or CloseExternalPools was set)
	// and is responsible for closing it on shutdown or hot reload.
	Owned bool

	// FromDSN indicates whether sqlflux created DB from a DSN string (as opposed to an
	// externally supplied NodeConfig.DB).
	FromDSN bool

	// Weight controls relative read-balancing frequency in [1, MaxNodeWeight].
	Weight int

	// InitialRole is the configured static/initial role of the node.
	InitialRole Role

	// Breaker tracks passive infrastructure failures for fast hot-path eviction.
	Breaker *Breaker

	// Counters holds shared cache-line-padded Master/Slave query counters for this pool.
	Counters *NodeCounters

	role           atomic.Int32
	probeConfirmed atomic.Bool
	probeFailures  atomic.Uint64
	lagEvicted     atomic.Bool
}

// CopyLagStateFrom copies lag-eviction edge state from a predecessor Node reused
// across UpdateShards so unchanged lagging replicas do not double-count LagEvictions.
func (n *Node) CopyLagStateFrom(prev *Node) {
	if n == nil || prev == nil {
		return
	}
	n.lagEvicted.Store(prev.lagEvicted.Load())
}

// Role returns the last observed role of the node.
func (n *Node) Role() Role {
	return Role(n.role.Load())
}

// SetRole atomically updates the node's observed role and returns the previous role.
func (n *Node) SetRole(r Role) Role {
	return Role(n.role.Swap(int32(r)))
}

// IncMasterQueries atomically increments the node's Master query counter.
func (n *Node) IncMasterQueries() {
	if n.Counters != nil {
		n.Counters.masterQueries.Add(1)
	}
}

// IncSlaveQueries atomically increments the node's Slave query counter.
func (n *Node) IncSlaveQueries() {
	if n.Counters != nil {
		n.Counters.slaveQueries.Add(1)
	}
}

// MasterQueries returns the total Master queries executed on this node.
func (n *Node) MasterQueries() uint64 {
	return n.Counters.MasterQueries()
}

// SlaveQueries returns the total Slave queries executed on this node.
func (n *Node) SlaveQueries() uint64 {
	return n.Counters.SlaveQueries()
}

func effectiveWeight(w int) int {
	if w <= 0 {
		return DefaultNodeWeight
	}
	if w > MaxNodeWeight {
		return MaxNodeWeight
	}
	return w
}

func gcd(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// Topology is a strictly immutable routing snapshot for a Cluster.
// Once published via atomic.Pointer.Store, neither Topology nor its Slaves slice
// may ever be mutated.
type Topology struct {
	// Master is the active primary node, or nil if unavailable or in SplitBrain.
	Master *Node

	// Slaves is the read-balancing pool, pre-expanded by each node's reduced Weight
	// (and optionally containing Master when IncludeMasterInReads is enabled).
	Slaves []*Node

	// SplitBrain is true when >= 2 nodes simultaneously report RoleMaster.
	SplitBrain bool
}

// ClusterOptions configures a Cluster instance.
type ClusterOptions struct {
	ShardID                  int
	Nodes                    []*Node
	Balancer                 Balancer
	ReadFromMasterIfNoSlaves bool
	IncludeMasterInReads     bool
	MultiPrimary             bool
}

// Cluster manages a single database shard (1 Master + 0..N Slaves, or N peers in
// MultiPrimary mode) with a 100% lock-free hot path backed by atomic.Pointer[Topology].
type Cluster struct {
	shardID                  int
	nodes                    []*Node
	topology                 atomic.Pointer[Topology]
	lastKnownMaster          atomic.Pointer[Node]
	activeProbe              atomic.Pointer[probeCall]
	balancer                 Balancer
	readFromMasterIfNoSlaves bool
	includeMasterInReads     bool
	multiPrimary             bool
	singleNode               bool
}

// NewCluster constructs a Cluster and publishes an initial immutable Topology
// derived from the nodes' initial roles without mutating caller-owned Node fields
// or clobbering already-discovered runtime roles.
func NewCluster(opts ClusterOptions) *Cluster {
	bal := opts.Balancer
	if bal == nil {
		bal = NewRoundRobin()
	}

	nodes := make([]*Node, len(opts.Nodes))
	copy(nodes, opts.Nodes)
	for _, n := range nodes {
		if n.Counters == nil {
			n.Counters = NewNodeCounters()
		}
		// Initialize role only if not yet set, preserving runtime role on hot reload.
		if n.InitialRole != RoleUnknown {
			n.role.CompareAndSwap(int32(RoleUnknown), int32(n.InitialRole))
		}
	}

	c := &Cluster{
		shardID:                  opts.ShardID,
		nodes:                    nodes,
		balancer:                 bal,
		readFromMasterIfNoSlaves: opts.ReadFromMasterIfNoSlaves,
		includeMasterInReads:     opts.IncludeMasterInReads,
		multiPrimary:             opts.MultiPrimary,
		singleNode:               len(nodes) == 1,
	}

	// Build initial topology from node roles.
	var master *Node
	var slaves []*Node
	masterCount := 0

	switch {
	case c.multiPrimary:
		if len(nodes) > 0 {
			master = nodes[0]
			slaves = nodes
			for _, n := range nodes {
				n.role.CompareAndSwap(int32(RoleUnknown), int32(RoleMaster))
			}
		}
	case c.singleNode:
		master = nodes[0]
		master.role.CompareAndSwap(int32(RoleUnknown), int32(RoleMaster))
	default:
		for _, n := range nodes {
			switch n.Role() {
			case RoleMaster:
				masterCount++
				if master == nil {
					master = n
				}
			case RoleSlave:
				slaves = append(slaves, n)
			}
		}
	}

	splitBrain := !c.multiPrimary && masterCount > 1
	if splitBrain {
		master = nil
	}
	c.Publish(master, slaves, splitBrain)
	return c
}

// MultiPrimary reports whether this cluster operates in symmetric multi-writer peer mode.
func (c *Cluster) MultiPrimary() bool {
	return c.multiPrimary
}

// ShardID returns the logical shard identifier of this cluster.
func (c *Cluster) ShardID() int {
	return c.shardID
}

// Nodes returns all physical nodes registered in this cluster.
// Callers must treat the returned slice as read-only.
func (c *Cluster) Nodes() []*Node {
	return c.nodes
}

// Snapshot atomically loads the current immutable Topology snapshot.
func (c *Cluster) Snapshot() *Topology {
	return c.topology.Load()
}

// LastKnownMaster returns the most recent non-nil Master node published for this
// cluster, preserving leader identity across transient leaderless (Master=nil) ticks.
func (c *Cluster) LastKnownMaster() *Node {
	return c.lastKnownMaster.Load()
}

// Publish creates a brand-new immutable Topology snapshot (pre-expanding node
// weights reduced by their GCD into Slaves) and swaps it atomically without
// blocking readers.
func (c *Cluster) Publish(master *Node, healthySlaves []*Node, splitBrain bool) {
	if splitBrain {
		master = nil
	}

	includeMaster := !c.multiPrimary && c.includeMasterInReads && master != nil
	count := len(healthySlaves)
	if includeMaster {
		count++
	}

	var weighted []*Node
	if count > 0 {
		// Compute GCD across participating weights to keep the snapshot slice minimal.
		divisor := 0
		for _, s := range healthySlaves {
			w := effectiveWeight(s.Weight)
			if divisor == 0 {
				divisor = w
			} else {
				divisor = gcd(divisor, w)
			}
		}
		if includeMaster {
			w := effectiveWeight(master.Weight)
			if divisor == 0 {
				divisor = w
			} else {
				divisor = gcd(divisor, w)
			}
		}
		if divisor <= 0 {
			divisor = 1
		}

		totalSlots := 0
		for _, s := range healthySlaves {
			totalSlots += effectiveWeight(s.Weight) / divisor
		}
		if includeMaster {
			totalSlots += effectiveWeight(master.Weight) / divisor
		}

		weighted = make([]*Node, 0, totalSlots)
		for _, s := range healthySlaves {
			slots := effectiveWeight(s.Weight) / divisor
			for range slots {
				weighted = append(weighted, s)
			}
		}
		if includeMaster {
			slots := effectiveWeight(master.Weight) / divisor
			for range slots {
				weighted = append(weighted, master)
			}
		}
	}

	if master != nil && !splitBrain {
		c.lastKnownMaster.Store(master)
	}

	c.topology.Store(&Topology{
		Master:     master,
		Slaves:     weighted,
		SplitBrain: splitBrain,
	})
}

func (c *Cluster) pickAvailable(nodes []*Node, nowNano int64, exclude *Node) *Node {
	n := len(nodes)
	if n == 0 {
		return nil
	}
	// Unsigned modulo prevents panics if a custom Balancer returns a negative index.
	start := int(uint(c.balancer.Next(n)) % uint(n))
	for i := range n {
		candidate := nodes[(start+i)%n]
		if candidate != exclude && candidate.Breaker.IsAvailable(nowNano) {
			return candidate
		}
	}
	return nil
}

func (c *Cluster) pickAny(nodes []*Node, exclude *Node) *Node {
	n := len(nodes)
	if n == 0 {
		return nil
	}
	start := int(uint(c.balancer.Next(n)) % uint(n))
	for i := range n {
		candidate := nodes[(start+i)%n]
		if candidate != exclude {
			return candidate
		}
	}
	return nil
}

// PickMaster atomically selects an active writable Master node.
// In MultiPrimary mode, writes are balanced across healthy peer nodes.
// Returns ErrSplitBrain if dual-master split-brain is active, or ErrNoMaster if none.
func (c *Cluster) PickMaster() (*Node, error) {
	if c.multiPrimary {
		return c.PickMasterExcluding(time.Now().UnixNano(), nil)
	}
	return c.PickMasterExcluding(0, nil)
}

// PickMasterExcluding selects an active writable Master (or healthy peer other than
// exclude in MultiPrimary mode) using caller-provided nowNano to avoid extra clock reads.
func (c *Cluster) PickMasterExcluding(nowNano int64, exclude *Node) (*Node, error) {
	topo := c.topology.Load()
	if topo == nil {
		return nil, ErrNoMaster
	}
	if c.multiPrimary {
		if peer := c.pickAvailable(topo.Slaves, nowNano, exclude); peer != nil {
			return peer, nil
		}
		if peer := c.pickAny(topo.Slaves, exclude); peer != nil {
			return peer, nil
		}
		return nil, ErrNoMaster
	}
	if topo.SplitBrain {
		return nil, ErrSplitBrain
	}
	if topo.Master == nil {
		return nil, ErrNoMaster
	}
	return topo.Master, nil
}

// PickSlave atomically selects a healthy, non-tripped Slave node for read queries.
// Single-node clusters always serve reads from their sole node. Multi-node clusters
// fall back to Master when ReadFromMasterIfNoSlaves is enabled and no Slaves are available.
func (c *Cluster) PickSlave(nowNano int64) (*Node, error) {
	return c.PickSlaveExcluding(nowNano, nil)
}

// PickSlaveExcluding selects an available read node different from exclude (if non-nil).
// Used by RetryOnReadError to transparently retry an idempotent SELECT on another replica.
func (c *Cluster) PickSlaveExcluding(nowNano int64, exclude *Node) (*Node, error) {
	topo := c.topology.Load()
	if topo == nil {
		return nil, ErrNoAvailableNodes
	}

	if candidate := c.pickAvailable(topo.Slaves, nowNano, exclude); candidate != nil {
		return candidate, nil
	}

	if c.multiPrimary && (c.singleNode || c.readFromMasterIfNoSlaves) {
		if peer := c.pickAny(topo.Slaves, exclude); peer != nil {
			return peer, nil
		}
		return nil, ErrNoAvailableNodes
	}

	if (c.singleNode || c.readFromMasterIfNoSlaves) && topo.Master != nil && topo.Master != exclude && !topo.SplitBrain {
		return topo.Master, nil
	}

	return nil, ErrNoAvailableNodes
}
