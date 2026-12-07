package main

import (
	"fmt"
	"net"
	"sort"
	"sync/atomic"
	"testing"
	"time"
)

func TestRoutingPerformance(t *testing.T) {
	const runs = 10
	const lookups = 100

	for _, size := range []int{8, 16, 32, 64, 128, 256, 512, 1024} {
		t.Run(fmt.Sprintf("nodes_%d", size), func(t *testing.T) {
			var rpcCount, ringRPCCount atomic.Int64

			// Count calls without changing the original TCP RPC implementation.
			countedCall := func(address, method string, request, reply any) error {
				rpcCount.Add(1)
				if method == "Chord.GetPredecessor" || method == "Chord.GetSuccessors" {
					ringRPCCount.Add(1)
				}
				return call(address, method, request, reply)
			}

			var nodes []*Node
			// Start real nodes with reproducible IDs and separate storage.
			for i := 0; i < size; i++ {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { listener.Close() })

				cfg := Config{
					Address:        listener.Addr().String(),
					IDOverride:     hashString(fmt.Sprintf("node-%d", i)).Text(16),
					SuccessorCount: 4,
					StorageRoot:    t.TempDir(),
				}
				n, err := NewNode(cfg, countedCall)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					n.PrimaryRoot.Close()
					n.ReplicaRoot.Close()
				})

				if i == 0 {
					n.create()
				} else if err := n.join(nodes[0].SelfRef.Address); err != nil {
					t.Fatal(err)
				}
				go rpcServer(listener, n)
				nodes = append(nodes, n)
				if len(nodes) > 1 {
					stabilizeBenchmarkRing(t, nodes)
				}
			}

			// Warm up the routing tables before measuring lookups.
			for i := 0; i < m; i++ {
				for _, n := range nodes {
					n.refreshBuckets() // On main, use n.refreshBuckets() instead.
				}
			}

			sorted := append([]*Node(nil), nodes...)
			sort.Slice(sorted, func(i, j int) bool {
				return sorted[i].SelfRef.ID.Cmp(sorted[j].SelfRef.ID) < 0
			})

			for run := 0; run < runs; run++ {
				var elapsed time.Duration
				var maxRingRPC int64
				var correct int
				rpcCount.Store(0)
				ringRPCCount.Store(0)

				for i := 0; i < lookups; i++ {
					index := run*lookups + i
					key := hashString(fmt.Sprintf("key-%d", index))
					source := nodes[index%size]

					// Calculate the expected Chord owner independently of Find.
					want := sorted[0].SelfRef
					for _, n := range sorted {
						if n.SelfRef.ID.Cmp(key) >= 0 {
							want = n.SelfRef
							break
						}
					}

					before := ringRPCCount.Load()
					start := time.Now()
					got, err := source.Find(key)
					elapsed += time.Since(start)

					steps := ringRPCCount.Load() - before
					if steps > maxRingRPC {
						maxRingRPC = steps
					}
					if err == nil && sameNode(got, want) {
						correct++
					}
				}

				fmt.Printf("RESULT nodes=%d run=%d lookups=%d avg_ms=%.6f avg_rpc=%.3f avg_ring_rpc=%.3f max_ring_rpc=%d correct=%d\n",
					size, run+1, lookups,
					float64(elapsed.Nanoseconds())/float64(lookups)/1e6,
					float64(rpcCount.Load())/float64(lookups),
					float64(ringRPCCount.Load())/float64(lookups),
					maxRingRPC, correct)

				if correct != lookups {
					t.Errorf("only %d/%d lookups found the correct owner", correct, lookups)
				}
			}
		})
	}
}

// Run the normal stabilization routine until every neighbor is correct.
func stabilizeBenchmarkRing(t *testing.T, nodes []*Node) {
	t.Helper()
	sorted := append([]*Node(nil), nodes...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].SelfRef.ID.Cmp(sorted[j].SelfRef.ID) < 0
	})
	for round := 0; round < 2*len(nodes)+10; round++ {
		for _, n := range nodes {
			n.stabilize()
		}
		ready := true
		for i, n := range sorted {
			pred := n.getPredecessor()
			succ := n.getSuccessors()
			if !pred.HasPredecessor || len(succ) == 0 ||
				!sameNode(pred.Node, sorted[(i+len(sorted)-1)%len(sorted)].SelfRef) ||
				!sameNode(succ[0], sorted[(i+1)%len(sorted)].SelfRef) {
				ready = false
				break
			}
		}
		if ready {
			return
		}
	}
	t.Fatal("ring did not stabilize")
}
