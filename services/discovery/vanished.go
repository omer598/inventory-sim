package discovery

import (
	"context"
	"errors"
	"fmt"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// sweepReplaced marks deleted the managed volumes, and the ones whose action
// is overdue, of which the cloud has nothing left: neither the volume nor
// any member of an array of its. The customer deleted them. sweep leaves
// these records alone, because a replaced volume is gone by design. It runs
// after sweep, which decides which members are gone.
func (d *Discovery) sweepReplaced(ctx context.Context, account string, inv *inventory) (int, error) {
	empty := inv.withoutVolumes(rt.Now(ctx))
	if len(empty) == 0 {
		return 0, nil
	}
	members, err := findIn(ctx, d.volumes, []string{"id", "source_id", "array_id", "status"}, account, "source_id", empty)
	if err != nil {
		return 0, fmt.Errorf("reading the members: %w", err)
	}
	of := map[string][]model.Volume{}
	for _, m := range members {
		of[m.SourceID] = append(of[m.SourceID], m)
	}
	var ops []store.Op
	for _, id := range empty {
		r := &inv.recs[inv.recAt[id]]
		if !allGone(*r, of[id]) {
			continue
		}
		exists, err := d.anyExists(ctx, account, r.Region, append(recordIDs(of[id]), id))
		if err != nil {
			return 0, err
		}
		if exists {
			continue
		}
		rt.Log(ctx).Warn("nothing is left of a replaced volume; marking it deleted", "account", account, "volume", id, "status", r.Status)
		conds := sameArray(*r)
		if r.Status == model.StatusMigrating {
			conds = append(conds, store.OlderThan("action_at", overdue))
		}
		ops = append(ops, store.UpdateOp(account, id, store.Update{Set: store.Fields{"status": model.StatusDeleted}, If: conds}))
		r.Status = model.StatusDeleted // nothing more to do for it in this run
	}
	return d.write(ctx, ops)
}

// anyExists asks the cloud for these volumes by name: a listing can miss
// some. A region that does not answer counts as a yes.
func (d *Discovery) anyExists(ctx context.Context, account, region string, ids []string) (bool, error) {
	for len(ids) > 0 {
		n := min(len(ids), cloud.MaxIDs)
		vols, err := describeByID(ctx, account, region, ids[:n])
		if err != nil {
			if errors.Is(err, rt.ErrJobTimeout) {
				return true, fmt.Errorf("confirming that volumes in %s are gone: %w", region, err)
			}
			rt.Log(ctx).Warn("volumes not confirmed gone", "account", account, "region", region, "err", err)
			return true, nil
		}
		if len(vols) > 0 {
			return true, nil
		}
		ids = ids[n:]
	}
	return false, nil
}

// withoutVolumes returns the managed volumes, and those with an overdue
// action, of which nothing was listed in a region that was.
func (inv *inventory) withoutVolumes(now time.Time) []string {
	var ids []string
	for _, r := range inv.recs {
		if r.Status != model.StatusManaged && !(r.Status == model.StatusMigrating && now.Sub(r.ActionAt) > overdue) {
			continue
		}
		if _, listed := inv.volAt[r.ID]; !listed && !inv.sources[r.ID] && inv.scanned(r.Region) {
			ids = append(ids, r.ID)
		}
	}
	return ids
}

// allGone reports whether the records of r's members say that none is left:
// all are deleted, and they account for the whole of r's array. An array
// whose members were never recorded says nothing.
func allGone(r model.Volume, members []model.Volume) bool {
	gone := 0
	for _, m := range members {
		if m.Status != model.StatusDeleted {
			return false
		}
		if m.ArrayID == r.ArrayID {
			gone++
		}
	}
	return r.ArrayID == "" || (gone > 0 && gone >= r.Members)
}
