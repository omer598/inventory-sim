package regression

import (
	"testing"
	"time"

	"inventory/model"
)

// Values no service knows: from a newer version of another service, or of
// the agent. They must not be taken for one that is known.

func TestDispatcherDropsAnUnknownKind(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, rec("vol-1", model.StatusMonitored))
	w.send(model.Actions, 0, model.ActionRequest{ActionID: "act-1", Account: acct, VolumeID: "vol-1", Kind: "snapshot", SizeGiB: 50})
	w.run(30*time.Second, dispatcherSvc)
	if r := w.record("vol-1"); r.Status != model.StatusMonitored || len(w.posts) != 0 {
		t.Errorf("status %q, %d posts: want monitored, none", r.Status, len(w.posts))
	}
	if n := len(w.queues[model.Actions]); n != 0 {
		t.Errorf("%d requests left on the queue", n)
	}
}

func TestDiscoveryLeavesAnUnknownStatus(t *testing.T) {
	w := account(t)
	w.vols = append(w.vols, vol("vol-1"))
	w.seed(model.Volumes, rec("vol-1", "archived"))
	w.discover()
	if r := w.record("vol-1"); r.Status != "archived" {
		t.Errorf("status %q, want archived", r.Status)
	}
}

func TestConnectionsDropAnUnknownKind(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, rec("vol-1", model.StatusMonitored))
	w.send(model.ConnectionEvents, 0, model.ConnectionEvent{Kind: "paused", Account: acct, Instance: "i-other", ConnectionID: "conn-x", At: w.now})
	w.run(30*time.Second, connectionsSvc)
	if r := w.record("vol-1"); r.Status != model.StatusMonitored {
		t.Errorf("status %q, want monitored", r.Status)
	}
	if n := len(w.queues[model.ConnectionEvents]); n != 0 {
		t.Errorf("%d events left on the queue", n)
	}
}

func TestStatusWriterDropsAnUnknownState(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, w.migrating("vol-1", "", "act-1", time.Minute))
	w.send(model.AgentReports, 0, model.Report{Account: acct, ActionID: "act-1", VolumeID: "vol-1", State: "paused", At: w.now, Members: []string{"vol-m"}})
	w.run(30*time.Second, statuswriterSvc)
	if r := w.record("vol-1"); r.Status != model.StatusMigrating {
		t.Errorf("status %q, want migrating", r.Status)
	}
	if r := w.record("vol-m"); r.ID != "" {
		t.Errorf("recorded a member on a report it does not know: %+v", r)
	}
	if n := len(w.queues[model.AgentReports]); n != 0 {
		t.Errorf("%d reports left on the queue", n)
	}
}
