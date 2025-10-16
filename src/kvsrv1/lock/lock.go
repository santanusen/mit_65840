package lock

import (
	"6.5840/kvtest1"
	"6.5840/kvsrv1/rpc"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk

	// Used as key to the k/v store.
	lockId string

	// Stamped as the value for the lockId in the k/v store to acquire lock.
	procId string

	// Lock acquired with version of the value in the k/v store.
	// 0 indicates lock not held by us.
	holdVersion rpc.Tversion
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// Use l as the key to store the "lock state" (you would have to decide
// precisely what the lock state is).
func MakeLock(ck kvtest.IKVClerk, l string) *Lock {
	lk := &Lock{
		ck: ck,
		lockId: l,
		procId: kvtest.RandValue(8),
		holdVersion: 0,
	}

	return lk
}

func (lk *Lock) Acquire() {

	if lk.holdVersion != 0 { // Already acquired
		return
	}

	acquired := false
	for !acquired {
		val, ver, err := lk.ck.Get(lk.lockId)
		if err == rpc.OK && val == lk.procId {
			// One of our previous calls to put was successful.
			// Record the hold version.
			acquired = true
			lk.holdVersion = ver
			break
		}
		if err == rpc.ErrNoKey || val == "" {
			// No one holds the lock. Try to grab it.
			if err == rpc.ErrNoKey {
				ver = 0
			}
			putErr := lk.ck.Put(lk.lockId, lk.procId, ver)
			if putErr == rpc.OK {
				// Acquired lock by successfully updating the
				// value. This update would bump up the version.
				// Record it in the hold version.
				acquired = true
				lk.holdVersion = ver + 1
				break
			}
		}
	}
}

func (lk *Lock) Release() {

	if lk.holdVersion == 0 {
		// We are not holding the lock.
		return
	}

	released := false
	for !released {
		err := lk.ck.Put(lk.lockId, "", lk.holdVersion)
		if err == rpc.OK || err == rpc.ErrVersion {
			// Either this attempt or a previous attempt to put
			// was successful.
			lk.holdVersion = 0
			released = true
		}
	}
}
