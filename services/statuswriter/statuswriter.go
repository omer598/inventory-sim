// Package statuswriter records what agents report about the actions they
// run: progress, success, failure.
//
// When an action succeeds, the volume is managed by the action's array:
// it records the array and its totals, retires the members of the array it
// replaced, which the agent deletes, and asks discovery to refresh the
// volume.
package statuswriter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// maxSkew is how far an agent's clock may be behind the dispatcher's before
// a report that ends an action is taken to be about an earlier attempt.
const maxSkew = 30 * time.Second

// errChanged: the volume's record changed while a report on it was handled.
var errChanged = errors.New("the volume's record changed meanwhile")

// StatusWriter is one replica.
type StatusWriter struct {
	volumes *store.Collection[model.Volume]
}

// New returns a replica.
func New() rt.Runner {
	return &StatusWriter{volumes: store.Open[model.Volume](model.Volumes)}
}

// Run takes agent reports until the simulation ends.
func (w *StatusWriter) Run(ctx context.Context) error {
	for {
		msgs, err := queue.Receive(ctx, model.AgentReports, 10, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		for _, m := range msgs {
			var rep model.Report
			if err := json.Unmarshal(m.Body, &rep); err != nil {
				rt.Log(ctx).Error("bad report", "err", err)
				_ = queue.Delete(ctx, model.AgentReports, m.Receipt)
				continue
			}
			if err := w.handle(ctx, rep); err != nil {
				rt.Log(ctx).Error("report failed", "volume", rep.VolumeID, "err", err)
				continue
			}
			if err := queue.Delete(ctx, model.AgentReports, m.Receipt); err != nil {
				rt.Log(ctx).Warn("delete failed", "err", err)
			}
		}
	}
}

func (w *StatusWriter) handle(ctx context.Context, rep model.Report) error {
	log := rt.Log(ctx).With("action", rep.ActionID, "volume", rep.VolumeID, "state", rep.State)
	vol, found, err := w.volumes.Get(ctx, rep.Account, rep.VolumeID)
	if err != nil {
		return fmt.Errorf("reading the volume: %w", err)
	}
	if !found {
		log.Info("no such volume; dropping")
		return nil
	}
	// The agent stamps the report and the dispatcher stamped the action, so
	// their times say little when the report is about that very action: the
	// agent's clock may be behind.
	if rep.ActionID != vol.ActionID && rep.At.Before(vol.ActionAt) {
		log.Info("report older than the volume's action; dropping")
		return nil
	}
	// A post that timed out is tried again under the same id, a minute later.
	// What the agent said of the first attempt does not end the second. If a
	// clock is so far behind that this drops the real answer, discovery ends
	// the action.
	if didNotRun(rep.State) && rep.At.Before(vol.ActionAt.Add(-maxSkew)) {
		log.Info("report of an earlier attempt; dropping")
		return nil
	}
	if rep.State == model.ReportRunning && rep.ActionID == vol.ArrayID {
		log.Info("progress of an action that already succeeded; dropping")
		return nil
	}
	var set store.Fields
	switch rep.State {
	case model.ReportRunning:
		set = store.Fields{"status": model.StatusMigrating, "progress": rep.Progress}
	case model.ReportSucceeded:
		set = store.Fields{"status": model.StatusManaged, "progress": 100, "array_id": rep.ActionID, "members": len(rep.Members),
			"size_gib": rep.SizeGiB, "iops": rep.IOPS, "throughput": rep.Throughput}
	case model.ReportFailed, model.ReportRejected, model.ReportPending:
		// The volume goes back to what it was; the optimizer asks again.
		log.Info("action did not run", "reason", rep.Reason)
		set = store.Fields{"status": model.StatusMonitored, "progress": 0, "action_id": vol.ArrayID}
		if vol.ArrayID != "" {
			set["status"] = model.StatusManaged
		}
	default:
		log.Error("unknown report state; dropping")
		return nil
	}
	// Record the members as soon as the agent reports them, once.
	for _, id := range rep.Members {
		member := model.Volume{Account: rep.Account, ID: id, Region: vol.Region, AttachedTo: vol.AttachedTo,
			InstanceType: vol.InstanceType, Status: model.StatusMember, SourceID: vol.ID, ArrayID: rep.ActionID}
		_, err := w.volumes.Put(ctx, member, store.Missing("rev"))
		if err != nil && !errors.Is(err, store.ErrConditionFailed) {
			return fmt.Errorf("recording member %s: %w", id, err)
		}
	}
	if rep.State == model.ReportSucceeded {
		if err := w.retire(ctx, vol, rep.ActionID); err != nil {
			return err
		}
	}
	// Other services, and the collector, write this record too: write only
	// what the report says, and only if no other action or status came between.
	unchanged := []store.Cond{store.Eq("status", vol.Status)}
	if vol.ActionID != "" { // the field may be absent
		unchanged = append(unchanged, store.Eq("action_id", vol.ActionID))
	}
	res, err := w.volumes.Update(ctx, vol.Account, vol.ID, store.Update{Set: set, If: unchanged})
	if err != nil {
		return fmt.Errorf("recording the report: %w", err)
	}
	if !res.Matched {
		return errChanged // the report comes back, and is judged by the new record
	}
	if rep.State != model.ReportSucceeded {
		return nil
	}
	body, _ := json.Marshal(model.Refresh{Account: vol.Account, VolumeID: vol.ID, Region: vol.Region, RequestedAt: rt.Now(ctx)})
	if err := queue.Send(ctx, model.DiscoveryRefresh, queue.Entry{Body: body}); err != nil {
		return fmt.Errorf("asking for a refresh: %w", err)
	}
	return nil
}

// didNotRun reports whether state says that the action did not run.
func didNotRun(state string) bool {
	return state == model.ReportFailed || state == model.ReportRejected || state == model.ReportPending
}

// retire marks deleted the members of the arrays that array, vol's new one,
// replaced.
func (w *StatusWriter) retire(ctx context.Context, vol model.Volume, array string) error {
	members, _, err := w.volumes.Find(ctx, store.Query{Where: []store.Cond{store.Eq("account", vol.Account), store.Eq("source_id", vol.ID)}, Limit: 1000})
	if err != nil {
		return fmt.Errorf("reading the members to retire: %w", err)
	}
	for _, m := range members {
		if m.Status != model.StatusMember || m.ArrayID == array {
			continue
		}
		_, err := w.volumes.Update(ctx, m.Account, m.ID, store.Update{Set: store.Fields{"status": model.StatusDeleted},
			If: []store.Cond{store.Eq("status", model.StatusMember), store.Eq("array_id", m.ArrayID)}})
		if err != nil {
			return fmt.Errorf("retiring member %s: %w", m.ID, err)
		}
	}
	return nil
}
