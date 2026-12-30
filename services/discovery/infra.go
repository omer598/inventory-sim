package discovery

import (
	"context"
	"errors"
	"fmt"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// plainFields are the fields discovery compares on every volume. Leaving
// the others out keeps a run on a large account cheap: the records are most
// of what discovery reads. Every field diff compares on a plain volume must
// be here.
func plainFields() []string {
	return []string{"id", "size_gib", "type", "iops", "throughput", "attached_to", "instance_type"}
}

// recordFields are plainFields, the region, and what tells arrays and their
// members.
func recordFields() []string {
	return append(plainFields(), "region", "source_id", "array_id", "members", "status", "action_at")
}

// liveRecords reads every record of the account that is not deleted.
//
// Nearly all of them are plain volumes, so those are read one status at a
// time, without the fields that say nothing about them. A record that
// changes status between two of the reads can be read twice, and then the
// first one counts, or not at all, and then recordsByID finds it once the
// cloud lists its volume.
func (d *Discovery) liveRecords(ctx context.Context, account string) ([]model.Volume, error) {
	out, err := findAll(ctx, d.volumes, recordFields(), store.Eq("account", account),
		store.In("status", model.StatusMigrating, model.StatusManaged, model.StatusMember))
	if err != nil {
		return nil, fmt.Errorf("reading the arrays and their members: %w", err)
	}
	for _, status := range []model.Status{model.StatusMonitored, model.StatusUnmonitored, model.StatusDetached} {
		recs, err := findAll(ctx, d.volumes, plainFields(), store.Eq("account", account), store.Eq("status", status))
		if err != nil {
			return nil, fmt.Errorf("reading the %s volumes: %w", status, err)
		}
		for i := range recs {
			recs[i].Status = status
		}
		out = append(out, recs...)
	}
	return out, nil
}

// recordsByID reads the records with these ids, deleted ones included.
func (d *Discovery) recordsByID(ctx context.Context, account string, ids []string) ([]model.Volume, error) {
	return findIn(ctx, d.volumes, recordFields(), account, "id", ids)
}

// connected returns the account's instances whose agent is connected.
func (d *Discovery) connected(ctx context.Context, account string) (map[string]bool, error) {
	conns, err := findAll(ctx, d.connections, []string{"id"}, store.Eq("account", account))
	return instances(conns), err
}

// connectedTo returns which of these instances' agents are connected.
func (d *Discovery) connectedTo(ctx context.Context, account string, ids []string) (map[string]bool, error) {
	conns, err := findIn(ctx, d.connections, []string{"id"}, account, "id", ids)
	return instances(conns), err
}

func instances(conns []model.Connection) map[string]bool {
	out := make(map[string]bool, len(conns))
	for _, c := range conns {
		out[c.Instance] = true
	}
	return out
}

// findIn reads the account's documents whose field is one of values.
func findIn[T any](ctx context.Context, c *store.Collection[T], fields []string, account, field string, values []string) ([]T, error) {
	var out []T
	for len(values) > 0 {
		n := min(len(values), store.MaxInValues)
		docs, err := findAll(ctx, c, fields, store.Eq("account", account), store.In(field, values[:n]...))
		if err != nil {
			return nil, err
		}
		out = append(out, docs...)
		values = values[n:]
	}
	return out, nil
}

// findAll reads every document that matches.
func findAll[T any](ctx context.Context, c *store.Collection[T], fields []string, where ...store.Cond) ([]T, error) {
	var out []T
	after := ""
	for {
		var page []T
		var next string
		err := retry(ctx, func() error {
			var err error
			page, next, err = c.Find(ctx, store.Query{Where: where, Fields: fields, Limit: store.MaxFindLimit, After: after})
			return err
		})
		if err != nil {
			return nil, err
		}
		out = append(out, page...)
		if next == "" {
			return out, nil
		}
		after = next
	}
}

// write applies ops and returns how many took effect. An op whose
// conditions no longer hold is dropped. The rest are retried until they are
// applied; that is safe because an op applied by a call that timed out no
// longer meets its own conditions, or sets the same values again.
func (d *Discovery) write(ctx context.Context, ops []store.Op) (int, error) {
	written := 0
	for len(ops) > 0 {
		n := min(len(ops), store.MaxBulkOps)
		batch := ops[:n]
		ops = ops[n:]
		err := retry(ctx, func() error {
			results, err := d.volumes.Bulk(ctx, batch)
			if err != nil {
				return err
			}
			var again []store.Op
			var failed error
			for i, r := range results {
				switch {
				case errors.Is(r.Err, store.ErrConditionFailed):
				case r.Err != nil:
					again, failed = append(again, batch[i]), r.Err
				case r.Matched || r.Inserted:
					written++
				default: // an update whose conditions no longer hold: dropped
				}
			}
			batch = again
			return failed
		})
		if err != nil {
			return written, fmt.Errorf("writing volume records: %w", err)
		}
	}
	return written, nil
}

// regionScan is everything in one region, or why it could not be listed.
type regionScan struct {
	region string
	vols   []cloud.Volume
	insts  []cloud.Instance
	err    error
}

// maxScans is how many regions of an account are listed at once. The cloud
// limits the rate per account and region, so regions do not compete for it:
// this bounds what a run holds open, not the rate.
const maxScans = 20

// scanRegions lists the account's regions side by side, each one page at a
// time. A region that fails says so in its scan. The error is only for a
// run that is out of time.
func scanRegions(ctx context.Context, account string, regions []string) ([]regionScan, error) {
	scans := make([]regionScan, len(regions))
	g := rt.NewGroup(ctx, maxScans)
	for i, region := range regions {
		g.Go(ctx, func(ctx context.Context) error {
			s := &scans[i]
			s.region = region
			s.vols, s.err = pages(ctx, func(p cloud.Page) ([]cloud.Volume, string, error) {
				return cloud.DescribeVolumes(ctx, account, region, nil, p)
			})
			if s.err != nil {
				s.err = fmt.Errorf("listing the volumes of %s: %w", region, s.err)
			} else {
				s.insts, s.err = pages(ctx, func(p cloud.Page) ([]cloud.Instance, string, error) {
					return cloud.DescribeInstances(ctx, account, region, nil, p)
				})
				if s.err != nil {
					s.err = fmt.Errorf("listing the instances of %s: %w", region, s.err)
				}
			}
			if errors.Is(s.err, rt.ErrJobTimeout) {
				return s.err
			}
			return nil
		})
	}
	return scans, g.Wait(ctx)
}

// describeByID describes the volumes that exist among ids.
func describeByID(ctx context.Context, account, region string, ids []string) ([]cloud.Volume, error) {
	return pages(ctx, func(p cloud.Page) ([]cloud.Volume, string, error) {
		return cloud.DescribeVolumes(ctx, account, region, ids, p)
	})
}

// pages reads a listing to its end.
func pages[T any](ctx context.Context, list func(cloud.Page) ([]T, string, error)) ([]T, error) {
	var out []T
	token := ""
	for {
		var page []T
		var next string
		err := retry(ctx, func() error {
			var err error
			page, next, err = list(cloud.Page{MaxResults: cloud.MaxResults, NextToken: token})
			return err
		})
		if err != nil {
			return nil, err
		}
		out = append(out, page...)
		if next == "" {
			return out, nil
		}
		token = next
	}
}

// retry repeats a call that failed for a passing reason, for about half a
// minute. The call must be safe to repeat.
func retry(ctx context.Context, fn func() error) error {
	wait := 250 * time.Millisecond
	for attempt := 1; ; attempt++ {
		err := fn()
		if attempt == 9 || !transient(err) {
			return err
		}
		if err := rt.Sleep(ctx, wait); err != nil {
			return err
		}
		wait = min(2*wait, 8*time.Second)
	}
}

func transient(err error) bool {
	return errors.Is(err, cloud.ErrThrottled) || errors.Is(err, cloud.ErrUnavailable) ||
		errors.Is(err, store.ErrUnavailable) || errors.Is(err, store.ErrTimeout) ||
		errors.Is(err, queue.ErrUnavailable)
}
