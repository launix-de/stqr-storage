// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"slices"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestPlacementGenerationBudget(t *testing.T) {
	a := transferRates{read: 100 << 20, out: 20 << 20}
	b := transferRates{write: 50 << 20, in: 10 << 20}
	if a.seconds(100<<20, b, true) != 10 || a.seconds(100<<20, b, false) != 2 {
		t.Fatal("wrong bottleneck")
	}
	for _, test := range []struct {
		name    string
		jobs    []placementJob
		want    []int
		seconds float64
		split   bool
	}{
		{"policy before profit", []placementJob{{index: 1, benefit: 1000, seconds: 9}, {index: 2, mandatory: true, benefit: 1, seconds: 3}, {index: 3, benefit: 5, seconds: 7}}, []int{2, 3}, 10, false},
		{"profit per second", []placementJob{{index: 1, benefit: 30, seconds: 9}, {index: 2, benefit: 20, seconds: 4}, {index: 3, benefit: 1, seconds: 6}}, []int{2, 3}, 10, false},
		{"ties and remainder", []placementJob{{index: 3, benefit: 4, seconds: 4}, {index: 2, benefit: 8, seconds: 8}, {index: 1, benefit: 8, seconds: 8}}, []int{1}, 8, false},
		{"over budget", []placementJob{{index: 4, benefit: 4, seconds: 10.01}, {index: 1, benefit: 200, seconds: 7}}, []int{4}, 0, true},
		{"mandatory split", []placementJob{{index: 2, benefit: 1, seconds: 11, mandatory: true}, {index: 3, benefit: 20, seconds: 12}}, []int{2}, 0, true},
		{"optional split waits", []placementJob{{index: 2, benefit: 1, seconds: 10, mandatory: true}, {index: 3, benefit: 20, seconds: 12}}, []int{2}, 10, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			for range 4 {
				var plan placementTargetMap
				var got []int
				for _, job := range plan.pack(slices.Clone(test.jobs)) {
					if job.split != test.split {
						t.Fatalf("unexpected split %v", job)
					}
					got = append(got, job.index)
				}
				if !slices.Equal(got, test.want) || plan.seconds != test.seconds {
					t.Fatalf("jobs %v duration %g", got, plan.seconds)
				}
				slices.Reverse(test.jobs)
			}
		})
	}
}

func TestPlacementReadCopyFutureValue(t *testing.T) {
	id := client.ID{1}
	row := client.RangeEntry{OwnerEpoch: 1, PolicyVersion: 1, Locations: []client.Location{{Node: client.ID{2}, Volume: client.ID{3}}}}
	left, right, err := client.SplitRange(row)
	if err != nil {
		t.Fatal(err)
	}
	dest := placementResource{Node: client.ID{4}, Capacity: 1 << 30, Free: 512 << 20}
	x := placementShape{bucket: id, copies: 1}
	m := map[rangeMetricKey]placementMeasurement{}
	key := rangeMetricKey{bucket: id}
	a, b := rangeMetricKey{id, left.Start, 1}, rangeMetricKey{id, right.Start, 1}
	m[key] = placementMeasurement{read: 8 << 20, load: loadStorage}
	m[a] = placementMeasurement{read: 4 << 20, cost: 64 << 20}
	m[b] = m[a]
	if gain, _ := readBenefit(x, row, m, dest, 128<<20, 8); gain != 0 {
		t.Fatal("uniform bucket split")
	}
	m[a] = placementMeasurement{read: 8 << 20, cost: 64 << 20}
	m[b] = placementMeasurement{cost: 64 << 20}
	if gain, split := readBenefit(x, row, m, dest, 128<<20, 8); gain <= 0 || !split {
		t.Fatal("discounted profitable grandchild ignored")
	}
	m[key] = placementMeasurement{read: 8 << 20, load: loadNetwork, near: row.Locations[0].Node, localRate: 8 << 20}
	if gain, _ := readBenefit(x, row, m, dest, 128<<20, 8); gain != 0 {
		t.Fatal("network benefit invented for local reads")
	}
	m[key] = placementMeasurement{read: 8 << 20, load: loadNetwork, near: dest.Node, localRate: 8 << 20}
	if gain, split := readBenefit(x, row, m, dest, 128<<20, 8); gain <= 0 || !split {
		t.Fatal("ignored remote demand")
	}
}
func TestPlacementPeerTopology(t *testing.T) {
	a := client.StatsSnapshot{Volumes: []client.VolumeStats{{ID: client.ID{1}}, {ID: client.ID{2}}}}
	b := a
	b.Volumes = slices.Clone(a.Volumes)
	slices.Reverse(b.Volumes)
	b.Volumes[0].IO.PhysicalWriteBytes++
	if placementTopologyChanged(&a, &b) {
		t.Fatal("stats reordering or IO triggered a solve")
	}
	b.Volumes[0].ID = client.ID{3}
	if !placementTopologyChanged(&a, &b) {
		t.Fatal("volume replacement missed")
	}
}

func TestPlacementParallelDeviceBudget(t *testing.T) {
	var p placementTargetMap
	jobs := p.pack([]placementJob{
		{index: 1, seconds: 8, resources: []client.ID{{1}, {2}}},
		{index: 2, seconds: 8, resources: []client.ID{{3}, {4}}},
		{index: 3, seconds: 8, resources: []client.ID{{2}, {5}}},
	})
	if len(jobs) != 2 || jobs[1].index != 2 || p.seconds != 8 || !p.partial {
		t.Fatalf("jobs=%v plan=%+v", jobs, p)
	}
}
