package discovery

import (
	"maps"
	"slices"
	"testing"

	"inventory/infra/cloud"
	"inventory/model"
)

func rec(id string, status model.Status) model.Volume {
	return model.Volume{ID: id, Region: "r1", SizeGiB: 10, Type: "gp3", IOPS: 3000, Throughput: 125,
		AttachedTo: "i-1", InstanceType: "m5.large", Status: status}
}

func vol(id string) cloud.Volume {
	return cloud.Volume{ID: id, Region: "r1", SizeGiB: 10, Type: "gp3", IOPS: 3000, Throughput: 125,
		State: "in-use", AttachedTo: "i-1"}
}

func member(id, src, act string, size int) cloud.Volume {
	v := vol(id)
	v.SizeGiB = size
	v.Tags = map[string]string{cloud.TagSource: src, cloud.TagArray: act}
	return v
}

func inventoryOf(recs []model.Volume, vols ...cloud.Volume) *inventory {
	inv := newInventory(recs)
	inv.addScan(regionScan{region: "r1", vols: vols, insts: []cloud.Instance{{ID: "i-1", Type: "m5.large"}}})
	return inv
}

func TestSaveOp(t *testing.T) {
	on := map[string]bool{"i-1": true}
	grown := vol("v")
	grown.SizeGiB = 20
	deleting := vol("v")
	deleting.State = "deleting"
	array := rec("v", model.StatusManaged)
	array.ArrayID = "a"
	resizing := rec("v", model.StatusMigrating)
	resizing.ArrayID = "a"
	for _, tc := range []struct {
		name  string
		recs  []model.Volume
		v     cloud.Volume
		conns map[string]bool
		write bool
	}{
		{"unchanged is not written", []model.Volume{rec("v", model.StatusMonitored)}, vol("v"), on, false},
		{"new", nil, vol("v"), on, true},
		{"new but already being deleted", nil, deleting, on, false},
		{"grown", []model.Volume{rec("v", model.StatusMonitored)}, grown, on, true},
		{"agent gone", []model.Volume{rec("v", model.StatusMonitored)}, vol("v"), nil, true},
		{"managed, original still listed", []model.Volume{array}, grown, on, false},
		{"resizing, original still listed", []model.Volume{resizing}, grown, on, false},
		{"optimizing, unchanged", []model.Volume{rec("v", model.StatusMigrating)}, vol("v"), nil, false},
		{"deleted, still listed", []model.Volume{rec("v", model.StatusDeleted)}, vol("v"), on, true}, // conditional on its age
		{"deleted, being deleted", []model.Volume{rec("v", model.StatusDeleted)}, deleting, on, false},
	} {
		if _, got := inventoryOf(tc.recs, tc.v).saveOp("acct", tc.v, tc.conns); got != tc.write {
			t.Errorf("%s: write = %v, want %v", tc.name, got, tc.write)
		}
	}
}

func TestWantStatus(t *testing.T) {
	detached := vol("v")
	detached.AttachedTo = ""
	for _, tc := range []struct {
		name string
		old  model.Status
		v    cloud.Volume
		on   bool
		want model.Status
	}{
		{"connected", model.StatusUnmonitored, vol("v"), true, model.StatusMonitored},
		{"not connected", model.StatusMonitored, vol("v"), false, model.StatusUnmonitored},
		{"detached", model.StatusMonitored, detached, true, model.StatusDetached},
		{"migrating is not ours", model.StatusMigrating, detached, true, model.StatusMigrating},
		{"member", "", member("v", "s", "a", 5), false, model.StatusMember},
	} {
		r := rec("v", tc.old)
		got := inventoryOf(nil, tc.v).want(r, tc.v, map[string]bool{"i-1": tc.on})
		if got.Status != tc.want {
			t.Errorf("%s: status %q, want %q", tc.name, got.Status, tc.want)
		}
		if tc.v.AttachedTo == "" && got.InstanceType != "" {
			t.Errorf("%s: kept instance type %q", tc.name, got.InstanceType)
		}
	}
}

func TestDiffNamesOnlyChangedFields(t *testing.T) {
	old, want := rec("v", model.StatusMonitored), rec("v", model.StatusDetached)
	want.AttachedTo, want.UsedGiB = "", 7
	set, conds := diff(old, want)
	if got := slices.Sorted(maps.Keys(set)); !slices.Equal(got, []string{"attached_to", "status"}) {
		t.Errorf("set %v", got)
	}
	if len(conds) != 2 {
		t.Errorf("%d conditions, want 2", len(conds))
	}
}

func TestMissing(t *testing.T) {
	elsewhere := rec("other-region", model.StatusMonitored)
	elsewhere.Region = "r2"
	inv := inventoryOf([]model.Volume{rec("here", model.StatusMonitored), rec("gone", model.StatusDetached),
		rec("gone-member", model.StatusMember), rec("managed", model.StatusManaged),
		rec("migrating", model.StatusMigrating), rec("deleted", model.StatusDeleted), elsewhere}, vol("here"))
	if got := inv.unlistedIDs(); !slices.Equal(got, []string{"gone", "gone-member", "other-region"}) {
		t.Errorf("unlisted %v", got)
	}
	missing := missingFrom("r1", inv.recs[1:])
	if got := recordIDs(missing); !slices.Equal(got, []string{"gone", "gone-member"}) {
		t.Errorf("missing %v", got)
	}
	if ops := deleteOps("acct", missing, []cloud.Volume{vol("gone")}); len(ops) != 1 {
		t.Errorf("%d deletes, want 1: the other volume still exists", len(ops))
	}
}

func TestTotals(t *testing.T) {
	managed := func(size int) []model.Volume {
		r := rec("s", model.StatusManaged)
		r.ArrayID, r.Members, r.SizeGiB = "new", 2, size
		return []model.Volume{r}
	}
	a, b, old := member("a", "s", "new", 30), member("b", "s", "new", 30), member("c", "s", "old", 25)
	for _, tc := range []struct {
		name string
		recs []model.Volume
		vols []cloud.Volume
		want int
	}{
		{"in step: the members' gp3 minimums do not count", managed(60), []cloud.Volume{a, b}, 0},
		{"grown by the agent", managed(50), []cloud.Volume{a, b}, 1},
		{"old array still listed", managed(60), []cloud.Volume{a, b, old}, 0},
		{"a member not listed yet", managed(60), []cloud.Volume{a}, 0},
		{"no members", managed(60), nil, 0},
		{"a member taken for lost is back", managed(60), []cloud.Volume{a, b, member("d", "s", "new", 30)}, 1},
	} {
		if ops := inventoryOf(tc.recs, tc.vols...).totalsOps("acct"); len(ops) != tc.want {
			t.Errorf("%s: %d writes, want %d", tc.name, len(ops), tc.want)
		}
	}
}
