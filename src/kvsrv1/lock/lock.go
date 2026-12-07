package lock

import (
	"time"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck       kvtest.IKVClerk
	lockname string
	id       string
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{ck: ck, lockname: lockname, id: kvtest.RandValue(8)}
	return lk
}

func (lk *Lock) Acquire() {
	for {
		val, ver, err := lk.ck.Get(lk.lockname)
		if err == rpc.ErrNoKey {
			err = lk.ck.Put(lk.lockname, lk.id, 0)
			if err == rpc.OK {
				return
			}
		} else if err == rpc.OK {
			if val == lk.id {
				return
			}
			if val != "" {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			err = lk.ck.Put(lk.lockname, lk.id, ver)
			if err == rpc.OK {
				return
			}
		}
	}
}

func (lk *Lock) Release() {
	val, ver, err := lk.ck.Get(lk.lockname)
	if err == rpc.ErrNoKey {
		return
	} else if err == rpc.OK {
		if val == lk.id {
			err = lk.ck.Put(lk.lockname, "", ver)
			if err == rpc.OK {
				return
			}
		}
	}
}
