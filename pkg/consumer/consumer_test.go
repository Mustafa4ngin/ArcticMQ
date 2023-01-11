package consumer

import (
	"testing"
	"time"
)

func TestGroupJoin(t *testing.T) {
	g := NewGroup("g1", "orders", 8)

	m, err := g.Join("member-1")
	if err != nil {
		t.Fatal(err)
	}
	if m.ID != "member-1" {
		t.Fatalf("expected member-1, got %s", m.ID)
	}
	if g.MemberCount() != 1 {
		t.Fatalf("expected 1 member, got %d", g.MemberCount())
	}
}

func TestGroupJoinDuplicate(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	g.Join("m1")

	_, err := g.Join("m1")
	if err != ErrAlreadyJoined {
		t.Fatalf("expected ErrAlreadyJoined, got %v", err)
	}
}

func TestGroupLeave(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	g.Join("m1")
	g.Join("m2")

	if err := g.Leave("m1"); err != nil {
		t.Fatal(err)
	}
	if g.MemberCount() != 1 {
		t.Fatalf("expected 1, got %d", g.MemberCount())
	}
}

func TestGroupLeaveNotFound(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	if err := g.Leave("nonexistent"); err != ErrMemberNotFound {
		t.Fatalf("expected ErrMemberNotFound, got %v", err)
	}
}

func TestGroupRebalanceSingleMember(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	g.Join("m1")

	parts := g.GetAssignment("m1")
	if len(parts) != 4 {
		t.Fatalf("single member should own all 4 partitions, got %d", len(parts))
	}
}

func TestGroupRebalanceTwoMembers(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	g.Join("m1")
	g.Join("m2")

	p1 := g.GetAssignment("m1")
	p2 := g.GetAssignment("m2")

	if len(p1) != 2 || len(p2) != 2 {
		t.Fatalf("expected 2+2 partition split, got %d+%d", len(p1), len(p2))
	}
}

func TestGroupRebalanceThreeMembers(t *testing.T) {
	g := NewGroup("g1", "orders", 8)
	g.Join("m1")
	g.Join("m2")
	g.Join("m3")

	total := 0
	for _, id := range []string{"m1", "m2", "m3"} {
		parts := g.GetAssignment(id)
		total += len(parts)
		if len(parts) < 2 {
			t.Fatalf("member %s got too few partitions: %d", id, len(parts))
		}
	}
	if total != 8 {
		t.Fatalf("total partitions should be 8, got %d", total)
	}
}

func TestGroupRebalanceAfterLeave(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	g.Join("m1")
	g.Join("m2")
	g.Leave("m2")

	parts := g.GetAssignment("m1")
	if len(parts) != 4 {
		t.Fatalf("after leave, remaining member should own all partitions, got %d", len(parts))
	}
}

func TestGroupPartitionOwner(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	g.Join("m1")

	for i := 0; i < 4; i++ {
		owner, ok := g.PartitionOwner(i)
		if !ok || owner != "m1" {
			t.Fatalf("partition %d: expected m1, got %s (ok=%v)", i, owner, ok)
		}
	}
}

func TestGroupHeartbeat(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	g.Join("m1")

	time.Sleep(10 * time.Millisecond)
	g.Heartbeat("m1")

	m, _ := g.GetMember("m1")
	if m.LastHeartbeat.Before(m.JoinedAt) {
		t.Fatal("heartbeat should update last heartbeat time")
	}
}

func TestGroupHeartbeatNotFound(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	if err := g.Heartbeat("nonexistent"); err != ErrMemberNotFound {
		t.Fatalf("expected ErrMemberNotFound, got %v", err)
	}
}

func TestGroupExpireMembers(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	g.Join("m1")
	g.Join("m2")

	time.Sleep(20 * time.Millisecond)

	g.Heartbeat("m2")

	expired := g.ExpireMembers(10 * time.Millisecond)
	if len(expired) != 1 || expired[0] != "m1" {
		t.Fatalf("expected m1 expired, got %v", expired)
	}
	if g.MemberCount() != 1 {
		t.Fatalf("expected 1 member, got %d", g.MemberCount())
	}
}

func TestGroupGeneration(t *testing.T) {
	g := NewGroup("g1", "orders", 4)

	g.Join("m1")
	gen1 := g.Generation

	g.Join("m2")
	gen2 := g.Generation

	if gen2 <= gen1 {
		t.Fatal("generation should increase on join")
	}

	g.Leave("m1")
	gen3 := g.Generation
	if gen3 <= gen2 {
		t.Fatal("generation should increase on leave")
	}
}

func TestOffsetStoreCommitFetch(t *testing.T) {
	s := NewOffsetStore()
	s.Commit("g1", 0, 100, "")

	offset, ok := s.Fetch("g1", 0)
	if !ok || offset != 100 {
		t.Fatalf("expected 100, got %d (ok=%v)", offset, ok)
	}
}

func TestOffsetStoreFetchMissing(t *testing.T) {
	s := NewOffsetStore()
	_, ok := s.Fetch("nonexistent", 0)
	if ok {
		t.Fatal("expected not found")
	}
}

func TestOffsetStoreFetchAll(t *testing.T) {
	s := NewOffsetStore()
	s.Commit("g1", 0, 100, "")
	s.Commit("g1", 1, 200, "")
	s.Commit("g1", 2, 300, "")

	all := s.FetchAll("g1")
	if len(all) != 3 {
		t.Fatalf("expected 3, got %d", len(all))
	}
	if all[1] != 200 {
		t.Fatalf("expected 200 for partition 1, got %d", all[1])
	}
}

func TestOffsetStoreReset(t *testing.T) {
	s := NewOffsetStore()
	s.Commit("g1", 0, 100, "")
	s.Reset("g1", 0)

	_, ok := s.Fetch("g1", 0)
	if ok {
		t.Fatal("expected not found after reset")
	}
}

func TestOffsetStoreResetGroup(t *testing.T) {
	s := NewOffsetStore()
	s.Commit("g1", 0, 100, "")
	s.Commit("g1", 1, 200, "")
	s.ResetGroup("g1")

	if s.FetchAll("g1") != nil {
		t.Fatal("expected nil after group reset")
	}
}

func TestOffsetStoreLag(t *testing.T) {
	s := NewOffsetStore()
	s.Commit("g1", 0, 50, "")

	lag := s.Lag("g1", 0, 100)
	if lag != 50 {
		t.Fatalf("expected lag 50, got %d", lag)
	}
}

func TestOffsetStoreLagNoCommit(t *testing.T) {
	s := NewOffsetStore()
	lag := s.Lag("g1", 0, 100)
	if lag != 100 {
		t.Fatalf("expected lag 100 (no commit), got %d", lag)
	}
}

func TestOffsetStoreTotalLag(t *testing.T) {
	s := NewOffsetStore()
	s.Commit("g1", 0, 80, "")
	s.Commit("g1", 1, 60, "")

	latest := map[int]uint64{0: 100, 1: 100, 2: 100}
	totalLag := s.TotalLag("g1", latest)
	// partition 0: 100-80=20, partition 1: 100-60=40, partition 2: 100 (no commit)
	if totalLag != 160 {
		t.Fatalf("expected total lag 160, got %d", totalLag)
	}
}

func TestOffsetStoreGroups(t *testing.T) {
	s := NewOffsetStore()
	s.Commit("g1", 0, 10, "")
	s.Commit("g2", 0, 20, "")

	groups := s.Groups()
	if len(groups) != 2 {
		t.Fatalf("expected 2 groups, got %d", len(groups))
	}
}

func TestOffsetStoreLastCommitTime(t *testing.T) {
	s := NewOffsetStore()
	before := time.Now()
	s.Commit("g1", 0, 100, "meta")
	after := time.Now()

	ts, ok := s.LastCommitTime("g1", 0)
	if !ok {
		t.Fatal("expected to find commit time")
	}
	if ts.Before(before) || ts.After(after) {
		t.Fatal("timestamp out of range")
	}
}

// --- Commit 41: consumer group rebalance, heartbeat, and expiry tests ---

func TestGroupRebalanceEvenDistribution(t *testing.T) {
	g := NewGroup("g1", "orders", 12)
	g.Join("m1")
	g.Join("m2")
	g.Join("m3")

	for _, id := range []string{"m1", "m2", "m3"} {
		parts := g.GetAssignment(id)
		if len(parts) != 4 {
			t.Fatalf("member %s should have 4 partitions, got %d", id, len(parts))
		}
	}
}

func TestGroupRebalanceUnevenDistribution(t *testing.T) {
	g := NewGroup("g1", "orders", 7)
	g.Join("m1")
	g.Join("m2")
	g.Join("m3")

	total := 0
	for _, id := range []string{"m1", "m2", "m3"} {
		parts := g.GetAssignment(id)
		total += len(parts)
	}
	if total != 7 {
		t.Fatalf("total should be 7, got %d", total)
	}
}

func TestGroupExpireMembersNone(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	g.Join("m1")

	expired := g.ExpireMembers(time.Hour)
	if len(expired) != 0 {
		t.Fatalf("expected 0 expired, got %d", len(expired))
	}
}

func TestGroupGetMemberNotFound(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	_, ok := g.GetMember("nonexistent")
	if ok {
		t.Fatal("expected not found")
	}
}

func TestGroupGetAssignmentNotFound(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	parts := g.GetAssignment("nonexistent")
	if parts != nil {
		t.Fatal("expected nil for nonexistent member")
	}
}

func TestGroupPartitionOwnerUnassigned(t *testing.T) {
	g := NewGroup("g1", "orders", 4)
	_, ok := g.PartitionOwner(0)
	if ok {
		t.Fatal("expected no owner for empty group")
	}
}

func TestManagerCreateGroup(t *testing.T) {
	m := NewManager()
	g, err := m.CreateGroup("g1", "orders", 4)
	if err != nil {
		t.Fatal(err)
	}
	if g.ID != "g1" {
		t.Fatalf("expected g1, got %s", g.ID)
	}
}

func TestManagerCreateGroupDuplicate(t *testing.T) {
	m := NewManager()
	m.CreateGroup("g1", "orders", 4)
	_, err := m.CreateGroup("g1", "orders", 4)
	if err != ErrGroupExists {
		t.Fatalf("expected ErrGroupExists, got %v", err)
	}
}

func TestManagerDeleteGroup(t *testing.T) {
	m := NewManager()
	m.CreateGroup("g1", "orders", 4)
	if err := m.DeleteGroup("g1"); err != nil {
		t.Fatal(err)
	}
	if err := m.DeleteGroup("g1"); err != ErrGroupNotFound {
		t.Fatalf("expected ErrGroupNotFound, got %v", err)
	}
}

func TestManagerListGroups(t *testing.T) {
	m := NewManager()
	m.CreateGroup("g1", "orders", 4)
	m.CreateGroup("g2", "events", 4)

	groups := m.ListGroups()
	if len(groups) != 2 {
		t.Fatalf("expected 2, got %d", len(groups))
	}
}

func TestManagerGroupCount(t *testing.T) {
	m := NewManager()
	m.CreateGroup("g1", "orders", 4)
	m.CreateGroup("g2", "events", 4)
	m.CreateGroup("g3", "logs", 4)

	if m.GroupCount() != 3 {
		t.Fatalf("expected 3, got %d", m.GroupCount())
	}
}

func TestManagerGetGroupNotFound(t *testing.T) {
	m := NewManager()
	_, err := m.GetGroup("nonexistent")
	if err != ErrGroupNotFound {
		t.Fatalf("expected ErrGroupNotFound, got %v", err)
	}
}

func TestOffsetStoreOverwrite(t *testing.T) {
	s := NewOffsetStore()
	s.Commit("g1", 0, 100, "first")
	s.Commit("g1", 0, 200, "second")

	offset, _ := s.Fetch("g1", 0)
	if offset != 200 {
		t.Fatalf("expected 200, got %d", offset)
	}
}