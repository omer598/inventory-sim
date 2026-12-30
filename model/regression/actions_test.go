package regression

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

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
