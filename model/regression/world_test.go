// Package regression runs the real services against a small in-memory
// stand-in for the infrastructure, to pin bugs that were fixed.
//
// The stand-in follows the documentation in infra/ and nothing else. It is
// here and not under services/ because it speaks infra/wire, which code
// under services/ must not import.
package regression

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"inventory/infra/rt"
	"inventory/infra/wire"
	"inventory/model"
)

const acct = "acct"

// world is the infrastructure. It runs one service goroutine at a time and
// moves its clock only when all of them wait, so a test is deterministic.
type world struct {
	t   *testing.T
	mu  sync.Mutex
	out chan<- *wire.Reply
	now time.Time
	end time.Time

	running int
	over    bool
	ready   []*wire.Request
	blocked []*wire.Request
	since   map[*wire.Request]time.Time
	nextID  int64
	service map[int64]string
	groupOf map[int64]int64
	groups  map[int64]*group

	docs   map[string]map[string]wire.Doc // collection to "account/id"
	queues map[string][]*message
	posts  []model.Command

	regions   []string
	regionErr map[string]string // region to error code
	vols      []wire.CloudVolume
	insts     []wire.CloudInstance
	unlisted  map[string]bool // exists, but a listing misses it
	lagging   map[string]bool // exists, but the cloud does not show it at all yet

	skew   map[string]time.Duration   // service to how far its clock is off
	before func(*wire.Request) string // an error code: the call fails, nothing applied
	after  func(*wire.Request) string // an error code: the call fails, but was applied
	calls  map[string]int             // op, and its first word, to calls
	log    bytes.Buffer
}

type group struct{ limit, active, peak int }

type message struct {
	id       string
	body     []byte
	visible  time.Time
	receives int
}

func newWorld(t *testing.T) *world {
	return &world{t: t, now: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC), running: 1,
		since: map[*wire.Request]time.Time{}, service: map[int64]string{}, groupOf: map[int64]int64{}, groups: map[int64]*group{},
		docs: map[string]map[string]wire.Doc{}, queues: map[string][]*message{}, regions: []string{"r1"},
		regionErr: map[string]string{}, unlisted: map[string]bool{}, lagging: map[string]bool{},
		skew: map[string]time.Duration{}, calls: map[string]int{}}
}

// run runs one replica of each service for d.
func (w *world) run(d time.Duration, services ...rt.Service) {
	w.t.Helper()
	w.end = w.now.Add(d)
	if err := rt.Main(w, &w.log, services); err != nil {
		w.t.Fatal(err)
	}
	if w.t.Failed() || testing.Verbose() {
		w.t.Log("service log:\n" + w.log.String())
	}
}

// Start, Send and Close make world a transport for rt.Main.
func (w *world) Start(replies chan<- *wire.Reply) { w.out = replies }
func (w *world) Close() error                     { return nil }
func (w *world) Send(req *wire.Request) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.over {
		w.reply(req, fail(wire.ErrCodeShutdown))
		return
	}
	w.running--
	w.ready = append(w.ready, req)
	w.step()
}

func fail(code string) *wire.Reply {
	if code == "" {
		return nil
	}
	return &wire.Reply{Err: &wire.Error{Code: code, Msg: code}}
}

func (w *world) reply(req *wire.Request, r *wire.Reply) {
	r.Seq = req.Seq
	r.Now = w.now.Add(w.skew[w.service[req.GID]]).UnixNano()
	w.out <- r
}

func (w *world) step() {
	for w.running == 0 {
		if len(w.ready) > 0 {
			sort.Slice(w.ready, func(i, j int) bool { return w.ready[i].GID < w.ready[j].GID })
			req := w.ready[0]
			w.ready = w.ready[1:]
			w.since[req] = w.now
			if !w.try(req) {
				w.blocked = append(w.blocked, req)
			}
			continue
		}
		woke := false
		for i, req := range w.blocked {
			if w.try(req) {
				w.blocked = slices.Delete(w.blocked, i, i+1)
				woke = true
				break
			}
		}
		if woke {
			continue
		}
		if len(w.blocked) == 0 {
			return
		}
		next := w.now.Add(time.Hour)
		for _, req := range w.blocked {
			if at := w.wake(req); at.Before(next) {
				next = at
			}
		}
		if !next.After(w.now) {
			next = w.now.Add(time.Millisecond)
		}
		if next.After(w.end) {
			w.over = true
			for _, req := range w.blocked {
				w.reply(req, fail(wire.ErrCodeShutdown))
			}
			return
		}
		w.now = next
	}
}

// wake returns when a blocked call can next make progress by itself.
func (w *world) wake(req *wire.Request) time.Time {
	switch req.Op {
	case "sleep":
		return w.since[req].Add(time.Duration(req.RT.D))
	case "queue.receive":
		at := w.since[req].Add(time.Duration(req.Queue.Wait))
		for _, m := range w.queues[req.Queue.Queue] {
			if m.visible.Before(at) {
				at = m.visible
			}
		}
		return at
	}
	return w.now.Add(time.Hour)
}

// try answers req, or reports that it has to wait.
func (w *world) try(req *wire.Request) bool {
	r := &wire.Reply{}
	started := 1 // goroutines that run once this is answered
	switch req.Op {
	case "hello":
		r.RT = &wire.RTReply{}
		for _, s := range req.RT.Services {
			w.nextID++
			w.service[w.nextID] = s.Name
			r.RT.Roots = append(r.RT.Roots, w.nextID)
		}
		started = len(r.RT.Roots)
	case "start":
		r.RT = &wire.RTReply{Service: w.service[req.GID]}
	case "done":
		if g := w.groups[w.groupOf[req.GID]]; g != nil {
			g.active--
		}
		if req.RT.Panic != "" {
			w.t.Errorf("a goroutine panicked: %s", req.RT.Panic)
		}
		started = 0
	case "crash":
		w.t.Errorf("a service crashed: %s", req.RT.Panic)
	case "spawn", "group.go":
		if req.Op == "group.go" {
			g := w.groups[req.RT.Group]
			if g.limit > 0 && g.active >= g.limit {
				return false
			}
			g.active++
			g.peak = max(g.peak, g.active)
		}
		w.nextID++
		w.service[w.nextID] = w.service[req.GID]
		w.groupOf[w.nextID] = req.RT.Group
		r.RT = &wire.RTReply{GID: w.nextID}
		started = 2
	case "group.new":
		w.nextID++
		w.groups[w.nextID] = &group{limit: req.RT.Limit}
		r.RT = &wire.RTReply{Group: w.nextID}
	case "group.wait":
		if w.groups[req.RT.Group].active > 0 {
			return false
		}
	case "newid":
		w.nextID++
		r.RT = &wire.RTReply{ID: fmt.Sprintf("%s-%d", req.RT.Prefix, w.nextID)}
	case "sleep":
		if w.now.Before(w.wake(req)) {
			return false
		}
	case "queue.receive":
		msgs := w.receive(req.Queue)
		if len(msgs) == 0 && w.now.Before(w.since[req].Add(time.Duration(req.Queue.Wait))) {
			return false
		}
		r.Queue = &wire.QueueReply{Msgs: msgs}
	default:
		w.now = w.now.Add(time.Millisecond)
		r = w.infra(req)
	}
	w.running += started
	w.reply(req, r)
	return true
}

func (w *world) infra(req *wire.Request) *wire.Reply {
	w.calls[req.Op]++
	w.calls[req.Op[:strings.Index(req.Op, ".")]]++
	if w.before != nil {
		if r := fail(w.before(req)); r != nil {
			return r
		}
	}
	r := &wire.Reply{}
	switch {
	case req.Store != nil:
		r = w.store(req.Op, req.Store)
	case req.Queue != nil:
		r.Queue = &wire.QueueReply{}
		switch req.Op {
		case "queue.delete":
			w.queues[req.Queue.Queue] = slices.DeleteFunc(w.queues[req.Queue.Queue], func(m *message) bool {
				return slices.Contains(req.Queue.Receipts, m.id)
			})
		case "queue.send", "queue.sendbatch":
			for _, e := range req.Queue.Entries {
				w.enqueue(req.Queue.Queue, e.Body, w.now.Add(time.Duration(e.Delay)))
				r.Queue.Errs = append(r.Queue.Errs, wire.Error{})
			}
		default:
			w.t.Errorf("the stand-in does not know %s", req.Op)
		}
	case req.Cloud != nil:
		r = w.cloud(req.Op, req.Cloud)
	case req.Agent != nil:
		var c model.Command
		if err := json.Unmarshal(req.Agent.Body, &c); err != nil {
			w.t.Errorf("bad command: %v", err)
		}
		w.posts = append(w.posts, c)
	default:
		w.t.Errorf("the stand-in does not know %s", req.Op)
	}
	if w.after != nil {
		if f := fail(w.after(req)); f != nil {
			return f
		}
	}
	return r
}

// Queues.

func (w *world) enqueue(queue string, body []byte, at time.Time) {
	w.nextID++
	w.queues[queue] = append(w.queues[queue], &message{id: fmt.Sprint("m-", w.nextID), body: body, visible: at})
}

// send puts a message on a queue, to be delivered after d.
func (w *world) send(queue string, d time.Duration, v any) {
	w.t.Helper()
	body, err := json.Marshal(v)
	if err != nil {
		w.t.Fatal(err)
	}
	w.enqueue(queue, body, w.now.Add(d))
}

func (w *world) receive(a *wire.QueueArgs) []wire.QMsg {
	hidden := time.Minute
	if strings.HasSuffix(a.Queue, "-jobs") {
		hidden = 15 * time.Minute
	}
	var out []wire.QMsg
	for _, m := range w.queues[a.Queue] {
		if len(out) < a.Max && !m.visible.After(w.now) {
			m.visible = w.now.Add(hidden)
			m.receives++
			out = append(out, wire.QMsg{ID: m.id, Receipt: m.id, Body: m.body, ReceiveCount: m.receives})
		}
	}
	return out
}

// Store.

func (w *world) coll(name string) map[string]wire.Doc {
	if w.docs[name] == nil {
		w.docs[name] = map[string]wire.Doc{}
	}
	return w.docs[name]
}

func (w *world) store(op string, a *wire.StoreArgs) *wire.Reply {
	docs, r := w.coll(a.Coll), &wire.Reply{Store: &wire.StoreReply{}}
	single := func(kind string) *wire.Reply {
		res := w.write(docs, wire.BulkOp{Kind: kind, Account: a.Account, ID: a.ID, Doc: a.Doc, Set: a.Set,
			SetOnInsert: a.SetOnInsert, Unset: a.Unset, If: a.If, Upsert: a.Upsert})
		r.Store.Result, r.Err = res, res.Err
		return r
	}
	switch op {
	case "store.get":
		if d, ok := docs[a.Account+"/"+a.ID]; ok {
			r.Store.Found, r.Store.Doc = true, project(d, a.Fields)
		}
	case "store.find":
		var keys []string
		for k, d := range docs {
			if k > a.After && w.holds(d, a.Where) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		limit := a.Limit
		if limit == 0 {
			limit = 100
		}
		if len(keys) > limit {
			keys = keys[:limit]
			r.Store.Next = keys[limit-1]
		}
		for _, k := range keys {
			r.Store.Docs = append(r.Store.Docs, project(docs[k], a.Fields))
		}
	case "store.put":
		return single("put")
	case "store.update":
		return single("update")
	case "store.delete":
		return single("delete")
	case "store.bulk":
		if len(a.Ops) > 500 {
			return fail(wire.ErrCodeInvalid)
		}
		for _, o := range a.Ops {
			r.Store.Results = append(r.Store.Results, w.write(docs, o))
		}
	default:
		w.t.Errorf("the stand-in does not know %s", op)
	}
	return r
}

func (w *world) write(docs map[string]wire.Doc, o wire.BulkOp) wire.ItemResult {
	if o.Kind == "put" {
		o.Account, o.ID = o.Doc["account"].S, o.Doc["id"].S
	}
	key := o.Account + "/" + o.ID
	old, found := docs[key]
	if !w.holds(old, o.If) {
		if o.Kind == "update" {
			return wire.ItemResult{}
		}
		return wire.ItemResult{Err: &wire.Error{Code: "condition_failed"}}
	}
	doc := wire.Doc{}
	switch o.Kind {
	case "delete":
		delete(docs, key)
		return wire.ItemResult{Matched: found}
	case "put":
		for k, v := range o.Doc {
			doc[k] = v
		}
	case "update":
		if !found && !o.Upsert {
			return wire.ItemResult{}
		}
		for k, v := range old {
			doc[k] = v
		}
		for k, v := range o.Set {
			doc[k] = v
		}
		for _, k := range o.Unset {
			delete(doc, k)
		}
		doc["account"], doc["id"] = value(o.Account), value(o.ID)
	default:
		w.t.Errorf("the stand-in does not know the write %q", o.Kind)
	}
	doc["created_at"] = value(w.now)
	if found {
		doc["created_at"] = old["created_at"]
	}
	doc["updated_at"] = value(w.now)
	doc["rev"] = value(old["rev"].I + 1)
	docs[key] = doc
	return wire.ItemResult{Matched: found, Modified: true, Inserted: !found, Doc: doc}
}

func project(d wire.Doc, fields []string) wire.Doc {
	out := wire.Doc{}
	for k, v := range d {
		if len(fields) == 0 || slices.Contains(fields, k) {
			out[k] = v
		}
	}
	return out
}

func (w *world) holds(d wire.Doc, conds []wire.Cond) bool {
	for _, c := range conds {
		v, ok := d[c.Field]
		cmp := 0
		if v.K == wire.KString {
			cmp = strings.Compare(v.S, c.V.S)
		} else if v.I != c.V.I {
			cmp = 1
			if v.I < c.V.I {
				cmp = -1
			}
		}
		in := ok && slices.Contains(c.Vs, v)
		limit := w.now.UnixNano() - c.V.I
		good := false
		switch c.Op {
		case wire.OpEq:
			good = ok && v == c.V
		case wire.OpNe:
			good = !ok || v != c.V
		case wire.OpIn:
			good = in
		case wire.OpNin:
			good = !in
		case wire.OpLt:
			good = ok && cmp < 0
		case wire.OpLte:
			good = ok && cmp <= 0
		case wire.OpGt:
			good = ok && cmp > 0
		case wire.OpGte:
			good = ok && cmp >= 0
		case wire.OpExists:
			good = ok
		case wire.OpNotExists:
			good = !ok
		case wire.OpOlderThan:
			good = ok && v.I < limit
		case wire.OpNewerThan:
			good = ok && v.I >= limit
		default:
			w.t.Errorf("the stand-in does not know the condition %v", c.Op)
		}
		if !good {
			return false
		}
	}
	return true
}

func value(v any) wire.Value {
	if t, ok := v.(time.Time); ok {
		return wire.Value{K: wire.KTime, I: t.UnixNano()}
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.String:
		return wire.Value{K: wire.KString, S: rv.String()}
	case reflect.Bool:
		return wire.Value{K: wire.KBool, B: rv.Bool()}
	case reflect.Int, reflect.Int64:
		return wire.Value{K: wire.KInt, I: rv.Int()}
	default:
		panic(fmt.Sprintf("the stand-in cannot store a %T", v))
	}
}

// seed stores a record as it is, a day old unless it says otherwise. Its
// empty strings are absent fields, which no condition on a value matches.
func (w *world) seed(coll string, rec any) {
	rv := reflect.ValueOf(rec)
	d := wire.Doc{"created_at": value(w.now.Add(-24 * time.Hour)), "updated_at": value(w.now.Add(-24 * time.Hour)), "rev": value(1)}
	for i := range rv.NumField() {
		f := rv.Field(i)
		if t, ok := f.Interface().(time.Time); (ok && t.IsZero()) || rv.Type().Field(i).Name == "Rev" || (f.Kind() == reflect.String && f.Len() == 0) {
			continue
		}
		d[rv.Type().Field(i).Tag.Get("store")] = value(f.Interface())
	}
	w.coll(coll)[d["account"].S+"/"+d["id"].S] = d
}

// set changes fields of a volume record as another writer would.
func (w *world) set(id string, fields wire.Doc) {
	w.write(w.coll(model.Volumes), wire.BulkOp{Kind: "update", Account: acct, ID: id, Set: fields})
}

// record returns a volume's record, zero when there is none.
func (w *world) record(id string) model.Volume {
	var out model.Volume
	rv := reflect.ValueOf(&out).Elem()
	d := w.coll(model.Volumes)[acct+"/"+id]
	for i := range rv.NumField() {
		v, ok := d[rv.Type().Field(i).Tag.Get("store")]
		f := rv.Field(i)
		switch {
		case !ok:
		case v.K == wire.KTime:
			f.Set(reflect.ValueOf(time.Unix(0, v.I).UTC()))
		case v.K == wire.KString:
			f.SetString(v.S)
		case v.K == wire.KInt:
			f.SetInt(v.I)
		default:
			w.t.Errorf("the stand-in cannot read %s of %s: kind %v", rv.Type().Field(i).Name, id, v.K)
		}
	}
	return out
}

// Cloud.

func (w *world) cloud(op string, a *wire.CloudArgs) *wire.Reply {
	if code := w.regionErr[a.Region]; code != "" {
		return fail(code)
	}
	r := &wire.CloudReply{}
	size := a.MaxResults
	if size == 0 {
		size = 100
	}
	from := 0
	_, _ = fmt.Sscan(a.NextToken, &from)
	page := func(n int) (int, int) {
		to := min(n, from+size)
		if to < n {
			r.NextToken = fmt.Sprint(to)
		}
		return min(from, n), to
	}
	switch op {
	case "cloud.regions":
		r.Regions = w.regions
	case "cloud.volumes":
		var all []wire.CloudVolume
		for _, v := range w.vols {
			if v.Region == a.Region && !w.lagging[v.ID] && (len(a.IDs) == 0 && !w.unlisted[v.ID] || slices.Contains(a.IDs, v.ID)) {
				all = append(all, v)
			}
		}
		lo, hi := page(len(all))
		for _, v := range all[lo:hi] { // a page is read first and filtered then
			match := true
			for k, want := range a.Tags {
				match = match && v.Tags[k] == want
			}
			if match {
				r.Volumes = append(r.Volumes, v)
			}
		}
	case "cloud.instances":
		var all []wire.CloudInstance
		for _, i := range w.insts {
			if i.Region == a.Region && (len(a.IDs) == 0 || slices.Contains(a.IDs, i.ID)) {
				all = append(all, i)
			}
		}
		lo, hi := page(len(all))
		r.Instances = all[lo:hi]
	default:
		w.t.Errorf("the stand-in does not know %s", op)
	}
	return &wire.Reply{Cloud: r}
}
