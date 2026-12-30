package regression

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"inventory/infra/wire"
	"inventory/model"
)

// Optimizer.

func (w *world) optimize(on bool) {
	w.seed(model.Accounts, model.AccountConfig{Account: acct, ID: acct, AutoOptimize: on, MinSizeGiB: 50, MaxPerRun: 2})
	w.send(model.OptimizerJobs, 0, model.Job{Account: acct})
	w.run(10*time.Minute, optimizerSvc)
	if n := len(w.queues[model.OptimizerJobs]); n != 0 {
		w.t.Errorf("%d jobs left on the queue", n)
	}
}

func (w *world) requests() map[string]model.ActionRequest {
	out := map[string]model.ActionRequest{}
	for _, m := range w.queues[model.Actions] {
		var r model.ActionRequest
		if err := json.Unmarshal(m.body, &r); err != nil {
			w.t.Fatal(err)
		}
		out[r.VolumeID] = r
	}
	return out
}

func TestOptimizerReadsTheSettingsOnce(t *testing.T) {
	w := account(t)
	for i := range 500 {
		w.seed(model.Volumes, rec(fmt.Sprintf("vol-%03d", i), model.StatusMonitored))
	}
	w.optimize(true)
	if n := w.calls["store"]; n > 5 {
		t.Errorf("%d store calls for 500 volumes", n)
	}
}

// A job that cannot be read never will be: it is deleted, but not silently,
// and the jobs after it still run.
func TestOptimizerReportsAJobItCannotRead(t *testing.T) {
	w := account(t)
	r := rec("vol-1", model.StatusMonitored)
	r.UsedGiB = 30
	w.seed(model.Volumes, r)
	w.enqueue(model.OptimizerJobs, []byte("{not json"), w.now)
	w.optimize(true) // sends a good job, and checks that none is left
	if n := strings.Count(w.log.String(), "bad job"); n != 1 {
		t.Errorf("reported %d times, want once", n)
	}
	if got := w.requests(); len(got) != 1 {
		t.Errorf("%d requests from the good job, want 1", len(got))
	}
}

// What the optimizer asks for stays as it was.
func TestOptimizerRequests(t *testing.T) {
	seed := func(w *world) {
		for id, used := range map[string]int{"vol-1": 30, "vol-2": 30, "vol-3": 30, "vol-unused": 0} {
			r := rec(id, model.StatusMonitored)
			r.UsedGiB, r.IOPS, r.Throughput = used, 4000, 200
			w.seed(model.Volumes, r)
		}
		for id, used := range map[string]int{"arr-fits": 60, "arr-full": 90} {
			r := managed(id, "act-1")
			r.UsedGiB, r.IOPS, r.Throughput = used, 4000, 200
			w.seed(model.Volumes, r)
		}
	}
	w := account(t)
	seed(w)
	w.optimize(true)
	got := w.requests()
	for id, want := range map[string]model.ActionRequest{
		"vol-1":    {Kind: model.KindOptimize, SizeGiB: 50},
		"vol-2":    {Kind: model.KindOptimize, SizeGiB: 50},
		"arr-full": {Kind: model.KindResize, SizeGiB: 150},
	} {
		if r := got[id]; r.Kind != want.Kind || r.SizeGiB != want.SizeGiB || r.IOPS != 4000 || r.Throughput != 200 || r.ActionID == "" {
			t.Errorf("%s: %+v", id, r)
		}
	}
	if len(got) != 3 {
		t.Errorf("%d requests, want 3: %v", len(got), got)
	}

	w = account(t)
	seed(w)
	w.optimize(false)
	if got := w.requests(); len(got) != 0 {
		t.Errorf("requests for an account that has it off: %v", got)
	}
}

// Dispatcher.

// request asks for an action on each of these volumes, act-<volume>.
func (w *world) request(ids ...string) {
	for _, id := range ids {
		w.send(model.Actions, 0, model.ActionRequest{ActionID: "act-" + id, Account: acct, VolumeID: id, Kind: model.KindOptimize, SizeGiB: 50, IOPS: 3000, Throughput: 125})
	}
}

func TestDispatcherKeepsConcurrentWrites(t *testing.T) {
	w := account(t)
	w.seed(model.Volumes, rec("vol-1", model.StatusMonitored))
	w.writeDuring(wire.Doc{"used_gib": value(77), "size_gib": value(200)})
	w.request("vol-1")
	w.run(30*time.Second, dispatcherSvc)
	r := w.record("vol-1")
	if r.UsedGiB != 77 || r.SizeGiB != 200 {
		t.Errorf("used %d, size %d: want 77, 200", r.UsedGiB, r.SizeGiB)
	}
	if r.Status != model.StatusMigrating || r.ActionID != "act-vol-1" || r.ActionAt.IsZero() || len(w.posts) != 1 {
		t.Errorf("not dispatched: status %q, action %q, %d posts", r.Status, r.ActionID, len(w.posts))
	}
}

// The other replica, or the customer, got to the volume first.
func TestDispatcherDoesNotStartOnAVolumeThatChanged(t *testing.T) {
	for name, change := range map[string]wire.Doc{
		"another action": {"status": value(model.StatusMigrating), "action_id": value("act-other")},
		"detached":       {"status": value(model.StatusDetached), "attached_to": value("")},
	} {
		t.Run(name, func(t *testing.T) {
			w := account(t)
			w.seed(model.Volumes, rec("vol-1", model.StatusMonitored))
			w.writeDuring(change)
			w.request("vol-1")
			w.run(3*time.Minute, dispatcherSvc)
			if r := w.record("vol-1"); r.Status != model.Status(change["status"].S) || r.ActionID != change["action_id"].S || len(w.posts) != 0 {
				t.Errorf("status %q, action %q, %d posts", r.Status, r.ActionID, len(w.posts))
			}
			if n := len(w.queues[model.Actions]); n != 0 {
				t.Errorf("%d requests left on the queue", n)
			}
		})
	}
}

func TestDispatcherUndoesOnlyItsOwnMark(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change wire.Doc
		status model.Status
		action string
	}{
		{"the collector wrote", wire.Doc{"used_gib": value(77)}, model.StatusMonitored, ""},
		{"the action ended", wire.Doc{"used_gib": value(77), "status": value(model.StatusManaged), "array_id": value("act-vol-1")}, model.StatusManaged, "act-vol-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := account(t)
			w.seed(model.Volumes, rec("vol-1", model.StatusMonitored))
			w.after = func(req *wire.Request) string {
				if req.Agent == nil {
					return ""
				}
				w.set("vol-1", tc.change)
				return wire.ErrCodeGone
			}
			w.request("vol-1")
			w.run(30*time.Second, dispatcherSvc)
			if r := w.record("vol-1"); r.Status != tc.status || r.ActionID != tc.action || r.UsedGiB != 77 {
				t.Errorf("status %q, action %q, used %d: want %q, %q, 77", r.Status, r.ActionID, r.UsedGiB, tc.status, tc.action)
			}
		})
	}
}

// A request that fails comes back alone. The others were handled: a busy
// one was already sent again, and would multiply.
func TestDispatcherDeletesWhatItHandled(t *testing.T) {
	w := account(t)
	busy := w.migrating("vol-running", "", "act-0", time.Minute)
	w.seed(model.Volumes, busy)
	w.seed(model.Volumes, rec("vol-busy", model.StatusMonitored))
	w.seed(model.Volumes, rec("vol-fails", model.StatusMonitored))
	w.before = func(req *wire.Request) string {
		if req.Op == "store.get" && req.Store.ID == "vol-fails" {
			return wire.ErrCodeUnavailable
		}
		return ""
	}
	w.request("vol-busy", "vol-fails", "vol-unknown")
	w.run(3*time.Minute+30*time.Second, dispatcherSvc)
	left := map[string]int{}
	for _, m := range w.queues[model.Actions] {
		var r model.ActionRequest
		_ = json.Unmarshal(m.body, &r)
		left[r.VolumeID]++
	}
	if len(left) != 2 || left["vol-busy"] != 1 || left["vol-fails"] != 1 {
		t.Errorf("left on the queue: %v, want vol-busy and vol-fails once each", left)
	}
}
