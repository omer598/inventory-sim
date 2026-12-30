package regression

import (
	"testing"
	"time"

	"inventory/infra/wire"
	"inventory/model"
)

// The agent detaches the original once it has switched to the array. That
// must not leave a managed volume that no instance, and so no agent, has.
func TestDiscoveryKeepsTheInstanceOfAVolumeBeingReplaced(t *testing.T) {
	for _, state := range []string{"available", "deleting"} {
		t.Run(state, func(t *testing.T) {
			w := account(t)
			w.seed(model.Volumes, w.migrating("vol-1", "", "act-1", 3*time.Minute))
			old := vol("vol-1")
			old.State, old.AttachedTo = state, ""
			w.vols = []wire.CloudVolume{old, member("m-1", "vol-1", "act-1"), member("m-2", "vol-1", "act-1")}
			w.discover()
			if r := w.record("vol-1"); r.AttachedTo != "i-1" || r.InstanceType != "m5.large" || r.Status != model.StatusMigrating {
				t.Errorf("attached to %q (%q), status %q", r.AttachedTo, r.InstanceType, r.Status)
			}
		})
	}
}

func TestDiscoveryTakesTheInstanceOfAManagedVolumeFromItsMembers(t *testing.T) {
	for _, tc := range []struct{ name, instance, kind string }{
		{"lost", "", ""},
		{"moved", "i-0", "m5.large"},
		{"other type", "i-1", "m5.small"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := account(t)
			r := managed("vol-1", "act-1")
			r.AttachedTo, r.InstanceType = tc.instance, tc.kind
			w.seed(model.Volumes, r)
			w.vols = []wire.CloudVolume{member("m-1", "vol-1", "act-1"), member("m-2", "vol-1", "act-1")}
			w.discover()
			if r := w.record("vol-1"); r.AttachedTo != "i-1" || r.InstanceType != "m5.large" {
				t.Errorf("attached to %q (%q), want i-1 (m5.large)", r.AttachedTo, r.InstanceType)
			}
		})
	}
	t.Run("members detached", func(t *testing.T) { // the agent may be moving them
		w := account(t)
		w.seed(model.Volumes, managed("vol-1", "act-1"))
		w.vols = []wire.CloudVolume{member("m-1", "vol-1", "act-1"), member("m-2", "vol-1", "act-1")}
		w.vols[0].AttachedTo = ""
		w.discover()
		if r := w.record("vol-1"); r.AttachedTo != "i-1" || r.Rev != 1 {
			t.Errorf("attached to %q, rev %d: want it left alone", r.AttachedTo, r.Rev)
		}
	})
}

func TestDiscoveryDeletesReplacedVolumesOfWhichNothingIsLeft(t *testing.T) {
	members := func(w *world, act string) {
		w.seed(model.Volumes, memberRec("m-1", "vol-1", act))
		w.seed(model.Volumes, memberRec("m-2", "vol-1", act))
	}
	for _, tc := range []struct {
		name string
		prep func(*world)
		want model.Status
	}{
		{"managed", func(w *world) {
			w.seed(model.Volumes, managed("vol-1", "act-1"))
			members(w, "act-1")
		}, model.StatusDeleted},
		{"optimize overdue", func(w *world) {
			w.seed(model.Volumes, w.migrating("vol-1", "", "act-1", stuck))
		}, model.StatusDeleted},
		{"resize overdue", func(w *world) {
			w.seed(model.Volumes, w.migrating("vol-1", "act-1", "act-2", stuck))
			members(w, "act-1")
		}, model.StatusDeleted},
		{"optimize still young", func(w *world) {
			w.seed(model.Volumes, w.migrating("vol-1", "", "act-1", 10*time.Minute))
		}, model.StatusMigrating},
		{"managed, members never recorded", func(w *world) {
			w.seed(model.Volumes, managed("vol-1", "act-1"))
		}, model.StatusManaged},
		{"managed, members just built", func(w *world) {
			w.seed(model.Volumes, managed("vol-1", "act-1"))
			for _, id := range []string{"m-1", "m-2"} {
				m := memberRec(id, "vol-1", "act-1")
				m.CreatedAt = w.now
				w.seed(model.Volumes, m)
			}
		}, model.StatusManaged},
		{"optimize overdue, new members just built", func(w *world) {
			w.seed(model.Volumes, w.migrating("vol-1", "", "act-1", stuck))
			m := memberRec("m-1", "vol-1", "act-1")
			m.CreatedAt = w.now
			w.seed(model.Volumes, m)
		}, model.StatusMigrating},
		{"a listing misses the original", func(w *world) {
			w.seed(model.Volumes, w.migrating("vol-1", "", "act-1", stuck))
			w.vols = []wire.CloudVolume{vol("vol-1")}
			w.unlisted["vol-1"] = true
		}, model.StatusMigrating},
		{"a listing misses the array", func(w *world) {
			w.seed(model.Volumes, managed("vol-1", "act-1"))
			for _, id := range []string{"m-1", "m-2"} { // recorded as deleted by mistake
				m := memberRec(id, "vol-1", "act-1")
				m.Status = model.StatusDeleted
				w.seed(model.Volumes, m)
				w.vols = append(w.vols, member(id, "vol-1", "act-1"))
				w.unlisted[id] = true
			}
		}, model.StatusManaged},
		{"region not listed", func(w *world) {
			w.seed(model.Volumes, w.migrating("vol-1", "", "act-1", stuck))
			w.regions = []string{"r1", "r2"}
			w.regionErr["r1"] = wire.ErrCodeUnavailable
		}, model.StatusMigrating},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := account(t)
			tc.prep(w)
			w.discover()
			w.wantStatus("vol-1", tc.want)
		})
	}
}

// An agent whose clock was set back connects "before" its last connection.
func TestConnectAfterTheAgentsClockWasSetBack(t *testing.T) {
	for name, back := range map[string]time.Duration{"far": -3 * time.Hour, "a little": -61 * time.Minute} {
		t.Run(name, func(t *testing.T) {
			w := account(t) // c-1 connected, and was recorded, an hour ago or more
			w.seed(model.Volumes, rec("vol-1", model.StatusMonitored))
			w.event(0, "connect", "c-2", back)
			w.event(5*time.Second, "disconnect", "c-1", back)
			w.run(time.Minute, connectionsSvc)
			if got := w.connection(); got != "c-2" {
				t.Errorf("connection %q, want c-2", got)
			}
			w.wantStatus("vol-1", model.StatusMonitored)
		})
	}
}

// writeDuring changes vol-1 as another service would, between the read and
// the write of the service under test.
func (w *world) writeDuring(fields wire.Doc) {
	done := false
	w.after = func(req *wire.Request) string {
		if !done && req.Store != nil && req.Store.Coll == model.Volumes && (req.Op == "store.get" || req.Op == "store.find") {
			done = true
			w.set("vol-1", fields)
		}
		return ""
	}
}

func TestConnectionsKeepConcurrentWrites(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, rec("vol-1", model.StatusUnmonitored))
	w.writeDuring(wire.Doc{"used_gib": value(77), "size_gib": value(200)})
	w.event(0, "connect", "c-2", 0)
	w.run(time.Minute, connectionsSvc)
	if r := w.record("vol-1"); r.Status != model.StatusMonitored || r.UsedGiB != 77 || r.SizeGiB != 200 {
		t.Errorf("status %q, used %d, size %d: want monitored, 77, 200", r.Status, r.UsedGiB, r.SizeGiB)
	}

	w = account(t)
	w.seed(model.Volumes, rec("vol-1", model.StatusMonitored))
	w.writeDuring(wire.Doc{"status": value(model.StatusMigrating), "action_id": value("act-1")})
	w.event(0, "disconnect", "c-1", 0)
	w.run(time.Minute, connectionsSvc)
	if r := w.record("vol-1"); r.Status != model.StatusMigrating || r.ActionID != "act-1" {
		t.Errorf("status %q, action %q: want migrating, act-1", r.Status, r.ActionID)
	}
}

func TestStatusWriterKeepsConcurrentWrites(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, w.migrating("vol-1", "", "act-1", time.Minute))
	w.writeDuring(wire.Doc{"used_gib": value(77), "attached_to": value("i-2")})
	w.report(0, "act-1", model.ReportSucceeded, 0)
	w.run(time.Minute, statuswriterSvc)
	r := w.record("vol-1")
	if r.UsedGiB != 77 || r.AttachedTo != "i-2" {
		t.Errorf("used %d, attached to %q: want 77, i-2", r.UsedGiB, r.AttachedTo)
	}
	if r.Status != model.StatusManaged || r.ArrayID != "act-1" || r.Members != 2 || r.SizeGiB != 100 || r.Progress != 100 {
		t.Errorf("the report was not recorded: %+v", r)
	}

	// A newer action took the volume: the report is judged again.
	w = account(t)
	w.seed(model.Volumes, w.migrating("vol-1", "", "act-1", time.Minute))
	w.writeDuring(wire.Doc{"action_id": value("act-2"), "action_at": value(w.now.Add(time.Minute))})
	w.report(0, "act-1", model.ReportFailed, 0)
	w.run(3*time.Minute, statuswriterSvc)
	if r := w.record("vol-1"); r.Status != model.StatusMigrating || r.ActionID != "act-2" {
		t.Errorf("status %q, action %q: want migrating, act-2", r.Status, r.ActionID)
	}
	if n := len(w.queues[model.AgentReports]); n != 0 {
		t.Errorf("%d reports left on the queue", n)
	}
}
