package discovery

import (
	"context"
	"fmt"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// overdue is how long after its start an action that is still not recorded
// as ended is taken to have ended unseen. Actions take minutes.
const overdue = 30 * time.Minute

// recoverActions ends the actions whose end was never recorded: the agent's last
// report was lost, or the command never reached the agent. Nobody else would
// end them, and while a volume is migrating the dispatcher starts nothing on
// its instance.
//
// The cloud shows what became of the action, because the agent deletes what
// the new array replaces only once it has switched to it:
//
//   - the new array is there and what it replaces is gone: it succeeded;
//   - what it replaces is there and no new array is: it did not run.
//
// Anything else is left alone.
func (d *Discovery) recoverActions(ctx context.Context, account string, inv *inventory) (int, error) {
	now := rt.Now(ctx)
	var late []model.Volume
	var insts []string
	for _, r := range inv.recs {
		if r.Status == model.StatusMigrating && now.Sub(r.ActionAt) > overdue && inv.scanned(r.Region) {
			late = append(late, r)
			if v, ok := inv.volume(r.ID); ok {
				insts = append(insts, attachedTo([]cloud.Volume{v})...)
			}
		}
	}
	if len(late) == 0 {
		return 0, nil
	}
	conns, err := d.connectedTo(ctx, account, insts)
	if err != nil {
		return 0, fmt.Errorf("reading the connections: %w", err)
	}
	var ops []store.Op
	built := inv.builtFor()
	for _, r := range late {
		set, outcome := inv.outcome(r, built[r.ID], conns)
		log := rt.Log(ctx).With("account", account, "volume", r.ID, "started", r.ActionAt)
		if set == nil {
			log.Warn("action overdue, and the cloud does not show how it ended")
			continue
		}
		log.Warn("action overdue; ending it", "outcome", outcome)
		// A new action, or a report of this one, changes one of these.
		conds := append(sameArray(r), store.OlderThan("action_at", overdue))
		ops = append(ops, store.UpdateOp(account, r.ID, store.Update{Set: set, If: conds}))
	}
	return d.write(ctx, ops)
}

// sameArray returns conditions that hold while r has its status and array.
// A volume without an array may lack the field, and then no condition on its
// value holds. It needs none: it gets an array only as it becomes managed.
func sameArray(r model.Volume) []store.Cond {
	conds := []store.Cond{store.Eq("status", r.Status)}
	if r.ArrayID != "" {
		conds = append(conds, store.Eq("array_id", r.ArrayID))
	}
	return conds
}

// builtArray is an array the cloud shows, and the action that built it.
type builtArray struct {
	action string
	array
}

// builtFor returns the arrays the cloud shows for each managed volume.
func (inv *inventory) builtFor() map[string][]builtArray {
	arrays := inv.arrays()
	out := map[string][]builtArray{}
	for _, v := range inv.vols { // in listing order: a map's changes from run to run
		k := [2]string{v.Tags[cloud.TagSource], v.Tags[cloud.TagArray]}
		if a, ok := arrays[k]; ok {
			out[k[0]] = append(out[k[0]], builtArray{k[1], a})
			delete(arrays, k)
		}
	}
	return out
}

// outcome returns the fields that end r's action the way built, the arrays
// the cloud shows for r, says it ended. It returns none when they do not
// say. The new array goes by its tag and not by the record's action: the
// dispatcher takes its mark back when a post times out, though the agent may
// have the command.
//
// IOPS and throughput stay: an action keeps the volume's.
func (inv *inventory) outcome(r model.Volume, built []builtArray, conns map[string]bool) (store.Fields, string) {
	orig, listed := inv.volume(r.ID)
	var current array
	var fresh []builtArray
	for _, b := range built {
		if b.action == r.ArrayID {
			current = b.array
		} else {
			fresh = append(fresh, b)
		}
	}
	switch {
	case len(fresh) == 1 && current.members == 0 && !listed && inv.allListed(r.ID, fresh[0].action):
		return store.Fields{"status": model.StatusManaged, "progress": 100, "action_id": fresh[0].action,
			"array_id": fresh[0].action, "members": fresh[0].members, "size_gib": fresh[0].size}, "succeeded"
	case len(fresh) == 0 && r.ArrayID != "" && current.complete(r):
		return store.Fields{"status": model.StatusManaged, "progress": 0, "action_id": r.ArrayID,
			"size_gib": current.size}, "did not run" // the agent may have grown it since
	case len(fresh) == 0 && r.ArrayID == "" && listed && orig.State != "deleting":
		r.Status = model.StatusUnmonitored // any that follows the cloud and the agents
		return store.Fields{"status": inv.want(r, orig, conns).Status, "progress": 0, "action_id": ""}, "did not run"
	}
	return nil, ""
}

// allListed reports whether the cloud listed every member the store has of
// the array action built for source.
func (inv *inventory) allListed(source, action string) bool {
	for _, m := range inv.recs {
		if m.Status == model.StatusMember && m.SourceID == source && m.ArrayID == action {
			if _, ok := inv.volume(m.ID); !ok {
				return false
			}
		}
	}
	return true
}

// volume returns the listed volume with this id.
func (inv *inventory) volume(id string) (cloud.Volume, bool) {
	i, ok := inv.volAt[id]
	if !ok {
		return cloud.Volume{}, false
	}
	return inv.vols[i], true
}

// scanned reports whether region was listed to the end.
func (inv *inventory) scanned(region string) bool {
	for _, r := range inv.regions {
		if r == region {
			return true
		}
	}
	return false
}
