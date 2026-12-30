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
