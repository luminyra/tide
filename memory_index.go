package tide

import "slices"

// memoryIndex holds sorted IDs only. It shares the store's transaction
// lock and undo log, so reads in a transaction see its own writes.
type memoryIndex map[indexKey][]string

type indexKey struct {
	kind      string
	state     State
	owner     string
	subject   string
	bySubject bool // the empty subject can itself be selected
}

func indexKeys(r record) [5]indexKey {
	var keys [5]indexKey
	if r.ID == "" {
		return keys
	}
	keys[0] = indexKey{kind: r.Kind}
	if r.State != "" {
		keys[1] = indexKey{kind: r.Kind, state: r.State}
		keys[2] = indexKey{kind: r.Kind, state: r.State, subject: r.Subject, bySubject: true}
	}
	if r.LeaseOwner != "" {
		keys[3] = indexKey{kind: r.Kind, owner: r.LeaseOwner}
		if r.State != "" {
			keys[4] = indexKey{kind: r.Kind, state: r.State, owner: r.LeaseOwner}
		}
	}
	return keys
}

func (idx memoryIndex) change(old, next record) {
	if old.Kind == next.Kind && old.State == next.State && old.Subject == next.Subject && old.LeaseOwner == next.LeaseOwner {
		return
	}
	before, after := indexKeys(old), indexKeys(next)
	for i, k := range before {
		if k == after[i] {
			continue
		}
		if k.kind != "" {
			ids := idx[k]
			pos, _ := slices.BinarySearch(ids, old.ID)
			if len(ids) == 1 {
				delete(idx, k)
			} else if pos == 0 {
				// Claiming the oldest item is the common case.
				ids[0] = ""
				idx[k] = ids[1:]
			} else {
				idx[k] = slices.Delete(ids, pos, pos+1)
			}
		}
		if k := after[i]; k.kind != "" {
			ids := idx[k]
			pos, _ := slices.BinarySearch(ids, next.ID)
			idx[k] = slices.Insert(ids, pos, next.ID)
		}
	}
}

func (idx memoryIndex) page(k indexKey, after string) []string {
	ids := idx[k]
	if after == "" {
		return ids
	}
	pos, ok := slices.BinarySearch(ids, after)
	if ok {
		pos++
	}
	return ids[pos:]
}

// candidates merges the selected queues in ID order. For large filters
// walk the kind index instead of comparing many heads per candidate.
func (idx memoryIndex) candidates(kind string, states []State, sel selector) func(func(string) bool) {
	return func(yield func(string) bool) {
		if len(states)*max(1, len(sel.subjects)) > 16 {
			for _, id := range idx.page(indexKey{kind: kind}, sel.after) {
				if !yield(id) {
					return
				}
			}
			return
		}
		var queues [][]string
		for _, state := range states {
			k := indexKey{kind: kind, state: state}
			if len(sel.subjects) == 0 {
				queues = append(queues, idx.page(k, sel.after))
				continue
			}
			k.bySubject = true
			for _, subject := range sel.subjects {
				k.subject = subject
				queues = append(queues, idx.page(k, sel.after))
			}
		}
		for {
			var id string
			for _, q := range queues {
				if len(q) > 0 && (id == "" || q[0] < id) {
					id = q[0]
				}
			}
			if id == "" || !yield(id) {
				return
			}
			for i, q := range queues {
				if len(q) > 0 && q[0] == id {
					queues[i] = q[1:]
				}
			}
		}
	}
}
