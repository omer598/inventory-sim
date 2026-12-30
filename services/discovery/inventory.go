package discovery

import (
	"slices"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/store"
	"inventory/model"
)

// settle is how long the cloud's listings may disagree with a change that
// was just made. It is well above the "minute or so" the cloud documents. A
// record younger than this is not deleted because a listing lacks its
// volume, and one deleted more recently than this does not come back
// because a listing still has it. Both are checked by the store, on its own
// clock.
const settle = 5 * time.Minute

// inventory is what one run knows of an account: the records in the store,
// and the volumes in the cloud.
type inventory struct {
	recs    []model.Volume
	recAt   map[string]int // id to index in recs
	vols    []cloud.Volume
	volAt   map[string]int    // id to index in vols
	types   map[string]string // instance id to instance type
	regions []string          // the regions listed to the end
	sources map[string]bool   // the volumes some listed member belongs to
}

func newInventory(recs []model.Volume) *inventory {
	inv := &inventory{recAt: map[string]int{}, volAt: map[string]int{}, types: map[string]string{}, sources: map[string]bool{}}
	inv.addRecords(recs)
	return inv
}

func (inv *inventory) addRecords(recs []model.Volume) {
	for _, r := range recs {
		if _, ok := inv.recAt[r.ID]; !ok {
			inv.recAt[r.ID] = len(inv.recs)
			inv.recs = append(inv.recs, r)
		}
	}
}

func (inv *inventory) addScan(s regionScan) {
	inv.regions = append(inv.regions, s.region)
	for _, v := range s.vols {
		if _, ok := inv.volAt[v.ID]; !ok {
			inv.volAt[v.ID] = len(inv.vols)
			inv.vols = append(inv.vols, v)
			if src := v.Tags[cloud.TagSource]; src != "" {
				inv.sources[src] = true
			}
		}
	}
	for _, i := range s.insts {
		inv.types[i.ID] = i.Type
	}
}

// unknownIDs returns the ids of the listed volumes that have no record here.
func (inv *inventory) unknownIDs() []string {
	var ids []string
	for _, v := range inv.vols {
		if _, ok := inv.recAt[v.ID]; !ok {
			ids = append(ids, v.ID)
		}
	}
	return ids
}

// saveOp returns the write that brings v's record in step with v, and
// whether one is needed. conns holds the instances whose agent is connected.
func (inv *inventory) saveOp(account string, v cloud.Volume, conns map[string]bool) (store.Op, bool) {
	i, found := inv.recAt[v.ID]
	if !found {
		if v.State == "deleting" {
			return store.Op{}, false
		}
		rec := inv.want(model.Volume{Account: account, ID: v.ID}, v, conns)
		return store.PutOp(rec, store.Missing("rev")), true
	}
	rec := inv.recs[i]
	if !rec.Status.Known() || ownedByArray(rec) || (rec.Status == model.StatusDeleted && v.State == "deleting") {
		return store.Op{}, false
	}
	set, conds := diff(rec, inv.want(rec, v, conns))
	if len(set) == 0 {
		return store.Op{}, false
	}
	conds = append(conds, store.Eq("status", rec.Status))
	if rec.Status == model.StatusDeleted {
		conds = append(conds, store.OlderThan("updated_at", settle))
	}
	return store.UpdateOp(account, v.ID, store.Update{Set: set, If: conds}), true
}

// ownedByArray reports whether the record describes an array and not a cloud
// volume. The volume it replaced can still be in a stale listing.
func ownedByArray(rec model.Volume) bool {
	return rec.Status == model.StatusManaged || (rec.Status == model.StatusMigrating && rec.ArrayID != "")
}

// want returns rec as it should be, given its volume.
func (inv *inventory) want(rec model.Volume, v cloud.Volume, conns map[string]bool) model.Volume {
	// Once an array is being built for it, a volume that is detached may
	// have been replaced already: then its array has its place.
	if rec.Status != model.StatusMigrating || !inv.sources[v.ID] {
		inv.attach(&rec, v.AttachedTo)
	}
	rec.Region = v.Region
	rec.SizeGiB = v.SizeGiB
	rec.Type = v.Type
	rec.IOPS = v.IOPS
	rec.Throughput = v.Throughput
	if src := v.Tags[cloud.TagSource]; src != "" {
		rec.SourceID = src
		rec.ArrayID = v.Tags[cloud.TagArray]
	}
	switch {
	case v.Tags[cloud.TagSource] != "":
		rec.Status = model.StatusMember
	case rec.Status == model.StatusMigrating: // the platform is working on it: not ours to change
	case v.AttachedTo == "":
		rec.Status = model.StatusDetached
	case conns[v.AttachedTo]:
		rec.Status = model.StatusMonitored
	default:
		rec.Status = model.StatusUnmonitored
	}
	return rec
}

// attach records that rec is attached to instance.
func (inv *inventory) attach(rec *model.Volume, instance string) {
	if t, ok := inv.types[instance]; ok {
		rec.InstanceType = t
	} else if rec.AttachedTo != instance {
		rec.InstanceType = "" // not attached, or to an instance not listed yet
	} // else the instance is the same and was not listed: its type stays
	rec.AttachedTo = instance
}

// diff returns the fields that turn old into want, and conditions that hold
// while those fields still have their old values. A volume never changes
// region, so a record's region is written once, when it is inserted.
func diff(old, want model.Volume) (store.Fields, []store.Cond) {
	set := store.Fields{}
	var conds []store.Cond
	str := func(name, o, w string) {
		if o == w {
			return
		}
		set[name] = w
		if o != "" { // the field may be absent
			conds = append(conds, store.Eq(name, o))
		}
	}
	num := func(name string, o, w int) {
		if o == w {
			return
		}
		set[name] = w
		if o != 0 {
			conds = append(conds, store.Eq(name, o))
		}
	}
	num("size_gib", old.SizeGiB, want.SizeGiB)
	str("type", old.Type, want.Type)
	num("iops", old.IOPS, want.IOPS)
	num("throughput", old.Throughput, want.Throughput)
	str("attached_to", old.AttachedTo, want.AttachedTo)
	str("instance_type", old.InstanceType, want.InstanceType)
	str("source_id", old.SourceID, want.SourceID)
	str("array_id", old.ArrayID, want.ArrayID)
	str("status", string(old.Status), string(want.Status))
	return set, conds
}

// unlistedIDs returns the ids of the records whose volumes were not listed.
func (inv *inventory) unlistedIDs() []string {
	var ids []string
	for _, r := range inv.recs {
		if _, listed := inv.volAt[r.ID]; !listed && hasVolume(r) {
			ids = append(ids, r.ID)
		}
	}
	return ids
}

// hasVolume reports whether the record's own volume should be in the cloud.
// A managed volume's is gone by design.
func hasVolume(r model.Volume) bool {
	switch r.Status {
	case model.StatusUnmonitored, model.StatusMonitored, model.StatusDetached, model.StatusMember:
		return true
	case model.StatusDeleted, model.StatusMigrating, model.StatusManaged:
		return false
	default: // unknown: nothing says that it can be deleted
		return false
	}
}

// missingFrom returns the unlisted records whose volumes should be in region.
func missingFrom(region string, unlisted []model.Volume) []model.Volume {
	var out []model.Volume
	for _, r := range unlisted {
		if r.Region == region && hasVolume(r) {
			out = append(out, r)
		}
	}
	return out
}

// deleteOps returns the writes that mark recs deleted, except those whose
// volumes are in still.
func deleteOps(account string, recs []model.Volume, still []cloud.Volume) []store.Op {
	exists := map[string]bool{}
	for _, v := range still {
		exists[v.ID] = true
	}
	var ops []store.Op
	for _, r := range recs {
		if exists[r.ID] {
			continue
		}
		ops = append(ops, store.UpdateOp(account, r.ID, store.Update{
			Set: store.Fields{"status": model.StatusDeleted},
			If:  []store.Cond{store.Eq("status", r.Status), store.OlderThan("created_at", settle)},
		}))
	}
	return ops
}

// array is what the cloud says of one array.
type array struct {
	members, size int
	instance      string // the one all members are attached to, or none
}

// arrays counts and sums the listed member volumes, by the managed volume they belong
// to and the action that built them: while one array replaces another, a
// volume has the members of both.
func (inv *inventory) arrays() map[[2]string]array {
	out := map[[2]string]array{}
	for _, v := range inv.vols {
		src := v.Tags[cloud.TagSource]
		if src == "" {
			continue
		}
		k := [2]string{src, v.Tags[cloud.TagArray]}
		a := out[k]
		if a.members == 0 {
			a.instance = v.AttachedTo
		} else if a.instance != v.AttachedTo {
			a.instance = ""
		}
		a.members++
		a.size += v.SizeGiB
		out[k] = a
	}
	return out
}

// complete reports whether a has every member of rec's array. It can have
// more: a member taken for lost that is back.
func (a array) complete(rec model.Volume) bool {
	return a.members > 0 && (rec.Members == 0 || a.members >= rec.Members)
}

// shortArrays returns the managed volumes with some, but not all, of their
// members listed.
func (inv *inventory) shortArrays() []string {
	arrays := inv.arrays()
	var ids []string
	for _, r := range inv.recs {
		a := arrays[[2]string{r.ID, r.ArrayID}]
		if r.Status == model.StatusManaged && a.members > 0 && a.members < r.Members {
			ids = append(ids, r.ID)
		}
	}
	return ids
}

// lostMemberOps returns the writes that correct the member counts of the
// short arrays whose missing members are all recorded as deleted, and those
// arrays' ids. members are the records of the short arrays' members. The
// counts change in inv too, so that totalsOps sees the arrays as complete.
func (inv *inventory) lostMemberOps(account string, members []model.Volume) ([]store.Op, []string) {
	gone := map[[2]string]int{}
	for _, m := range members {
		if _, listed := inv.volAt[m.ID]; !listed && m.Status == model.StatusDeleted {
			gone[[2]string{m.SourceID, m.ArrayID}]++
		}
	}
	arrays := inv.arrays()
	var ops []store.Op
	var ids []string
	for _, id := range inv.shortArrays() {
		r := &inv.recs[inv.recAt[id]]
		k := [2]string{r.ID, r.ArrayID}
		left := arrays[k].members
		if left+gone[k] < r.Members {
			continue // one is missing, and not known to be gone
		}
		ops = append(ops, store.UpdateOp(account, id, store.Update{Set: store.Fields{"members": left}, If: []store.Cond{
			store.Eq("status", model.StatusManaged), store.Eq("array_id", r.ArrayID), store.Eq("members", r.Members)}}))
		ids = append(ids, id)
		r.Members = left
	}
	return ops, ids
}

// totalsOps returns the writes that bring managed volumes in step with their
// arrays: their sizes, which agents grow on their own, and the instance the
// members are attached to, whose agent the dispatcher asks for resizes. An array with members
// missing from the listing is left for the next run: its sum would be wrong.
//
// IOPS and throughput stay as the agent reported them. Growing an array
// does not change them, and the members' do not add up to them: the cloud
// gives a gp3 member at least 3000 IOPS and 125 MB/s, however little of the
// array's it was asked for. The optimizer builds the next array from the
// record, so recording the sum would ask for more at every resize.
func (inv *inventory) totalsOps(account string) []store.Op {
	arrays := inv.arrays()
	var ops []store.Op
	for _, r := range inv.recs {
		if r.Status != model.StatusManaged {
			continue
		}
		a := arrays[[2]string{r.ID, r.ArrayID}]
		if !a.complete(r) {
			continue
		}
		want := r
		want.SizeGiB = a.size
		if a.instance != "" {
			inv.attach(&want, a.instance)
		}
		set, conds := diff(r, want)
		if len(set) == 0 {
			continue
		}
		conds = append(conds, store.Eq("status", model.StatusManaged), store.Eq("array_id", r.ArrayID))
		ops = append(ops, store.UpdateOp(account, r.ID, store.Update{Set: set, If: conds}))
	}
	return ops
}

func recordIDs(recs []model.Volume) []string {
	ids := make([]string, 0, len(recs))
	for _, r := range recs {
		ids = append(ids, r.ID)
	}
	return ids
}

// attachedTo returns the instances vols are attached to, each once.
func attachedTo(vols []cloud.Volume) []string {
	var ids []string
	for _, v := range vols {
		if v.AttachedTo != "" {
			ids = append(ids, v.AttachedTo)
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}
