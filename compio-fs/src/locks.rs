use std::{
    collections::{BTreeMap, btree_map::Entry},
    io,
    ops::Bound,
    os::windows::io::AsRawHandle,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
};

use windows_sys::Win32::{
    Foundation::GetLastError, Storage::FileSystem::UnlockFileEx, System::IO::OVERLAPPED,
};

#[derive(Clone, Debug, Eq, PartialEq)]
struct LockRecord {
    offset: u64,
    len: u64,
    count: usize,
    exclusive: bool,
    pending_acquisitions: usize,
    release_pending: bool,
    // Acquisitions that their dropped futures never reported and that could
    // not be released at once: the record was exclusive or had an unlock in
    // flight.
    owed_unlocks: usize,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct LockMap {
    records: BTreeMap<u64, LockRecord>,
}

impl LockMap {
    fn try_acquire(&mut self, offset: u64, len: u64, exclusive: bool) -> bool {
        let Some(end) = range_end(offset, len) else {
            return false;
        };
        let start = offset;
        let candidate = self
            .records
            .range((Bound::Included(start), Bound::Unbounded))
            .next()
            .map(|(&candidate_end, record)| (candidate_end, record.offset, record.len));

        if let Some((candidate_end, candidate_offset, candidate_len)) = candidate {
            if candidate_offset == offset && candidate_end == end && candidate_len == len {
                return match self.records.entry(candidate_end) {
                    Entry::Occupied(mut entry) => entry.get_mut().try_acquire(exclusive),
                    Entry::Vacant(_) => false,
                };
            }
            if candidate_offset <= end {
                return false;
            }
        }

        match self.records.entry(end) {
            Entry::Vacant(entry) => {
                entry.insert(LockRecord::new(offset, len, exclusive));
                true
            }
            Entry::Occupied(_) => false,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct SharedLockMap {
    // The map includes held locks and in-flight reservations.
    state: Arc<Mutex<LockState>>,
}

#[derive(Debug, Default)]
struct LockState {
    map: LockMap,
    // Drop needs an owned handle independent of SharedFd and a runtime.
    cleanup_file: Option<std::fs::File>,
}

impl LockState {
    // Issues the owed native unlocks once the record is no longer exclusive
    // and has no unlock in flight, and removes a record that has no count
    // left.
    fn settle(&mut self, end: u64) {
        let Some(record) = self.map.records.get_mut(&end) else {
            return;
        };
        while !record.exclusive && !record.release_pending && record.owed_unlocks > 0 {
            let Some(file) = self.cleanup_file.as_ref() else {
                break;
            };
            if unlock_best_effort(file, record.offset, record.len).is_err() {
                break;
            }
            record.owed_unlocks -= 1;
            record.count -= 1;
        }
        if record.count == 0 {
            self.map.records.remove(&end);
        }
    }
}

impl Drop for LockState {
    fn drop(&mut self) {
        let Some(file) = self.cleanup_file.take() else {
            return;
        };

        clear_locks(&self.map, |offset, len| {
            unlock_best_effort(&file, offset, len)
        });
    }
}

fn clear_locks(map: &LockMap, mut unlock: impl FnMut(u64, u64) -> io::Result<()>) {
    for record in map.records.values() {
        for _ in 0..record.count {
            // Drop cannot return native errors; handle closure releases
            // any range that best-effort unlock could not release.
            let _ = unlock(record.offset, record.len);
        }
    }
}

fn unlock_best_effort(file: &std::fs::File, offset: u64, len: u64) -> io::Result<()> {
    let mut overlapped = OVERLAPPED::default();
    overlapped.Anonymous.Anonymous.Offset = offset as u32;
    overlapped.Anonymous.Anonymous.OffsetHigh = (offset >> 32) as u32;
    // SAFETY: the handle and the OVERLAPPED are live for the call.
    // UnlockFileEx is synchronous and queues no completion packet.
    let result = unsafe {
        UnlockFileEx(
            file.as_raw_handle(),
            0,
            len as u32,
            (len >> 32) as u32,
            &mut overlapped,
        )
    };
    if result != 0 {
        Ok(())
    } else {
        // SAFETY: GetLastError has no pointer or handle preconditions.
        let error = unsafe { GetLastError() };
        Err(io::Error::from_raw_os_error(error as _))
    }
}

#[derive(Clone, Copy, Debug)]
struct ReservationInfo {
    end: u64,
    offset: u64,
    len: u64,
    exclusive: bool,
}

// States of the future that waits for an acquisition.
const CALLER_WAITING: u8 = 0;
const CALLER_DROPPED: u8 = 1;
const LOCK_ACQUIRED: u8 = 2;

#[derive(Debug)]
pub(super) struct LockReservation {
    owner: SharedLockMap,
    // Dropping this token does not establish that the native operation failed.
    info: Option<ReservationInfo>,
    caller: Arc<AtomicU8>,
}

/// Held by the future that waits for an acquisition. If the future is dropped
/// before it returns the result, nobody knows about a lock that the operation
/// acquires, so that lock is released.
#[derive(Debug)]
pub(super) struct LockWaiter {
    owner: SharedLockMap,
    info: ReservationInfo,
    caller: Arc<AtomicU8>,
    delivered: bool,
}

impl LockWaiter {
    /// The future returned the result of the acquisition to its caller.
    pub(super) fn delivered(mut self) {
        self.delivered = true;
    }
}

impl Drop for LockWaiter {
    fn drop(&mut self) {
        if !self.delivered && self.caller.swap(CALLER_DROPPED, Ordering::AcqRel) == LOCK_ACQUIRED {
            self.owner.release_abandoned(self.info);
        }
    }
}

impl SharedLockMap {
    pub(super) fn try_reserve(
        &self,
        offset: u64,
        len: u64,
        exclusive: bool,
    ) -> Option<LockReservation> {
        let mut state = self.state.lock().expect("lock poisoned");
        let end = range_end(offset, len)?;

        if state.map.records.get(&end).is_some_and(|record| {
            record.offset == offset && record.len == len && record.release_pending
        }) {
            return None;
        }

        if !state.map.try_acquire(offset, len, exclusive) {
            return None;
        }
        state
            .map
            .records
            .get_mut(&end)
            .expect("successful acquisition reservation has a record")
            .pending_acquisitions += 1;

        Some(LockReservation {
            owner: self.clone(),
            info: Some(ReservationInfo {
                end,
                offset,
                len,
                exclusive,
            }),
            caller: Arc::new(CALLER_WAITING.into()),
        })
    }

    // Releases one acquisition that its dropped future never reported.
    // The record stays held when the native unlock cannot be issued.
    fn release_abandoned(&self, reservation: ReservationInfo) {
        let mut state = self.state.lock().expect("lock poisoned");
        let Some(record) = state.map.records.get_mut(&reservation.end) else {
            return;
        };
        if record.offset != reservation.offset || record.len != reservation.len {
            return;
        }
        // UnlockFileEx releases the exclusive lock of a range first, so it
        // cannot release a shared acquisition from an exclusive record. An
        // unlock in flight owns `release_pending`. In both cases the unlock
        // is owed until `settle` can issue it.
        if record.release_pending || (record.exclusive && !reservation.exclusive) {
            record.owed_unlocks += 1;
            return;
        }
        let Some(file) = state.cleanup_file.as_ref() else {
            return;
        };
        if unlock_best_effort(file, reservation.offset, reservation.len).is_err() {
            return;
        }
        let record = state
            .map
            .records
            .get_mut(&reservation.end)
            .expect("the record was found under this lock");
        record.finish_release(true);
        state.settle(reservation.end);
    }

    pub(super) fn ensure_cleanup_file(
        &self,
        make_file: impl FnOnce() -> io::Result<std::fs::File>,
    ) -> io::Result<()> {
        let mut state = self.state.lock().expect("lock poisoned");
        if state.cleanup_file.is_none() {
            state.cleanup_file = Some(make_file()?);
        }
        Ok(())
    }

    pub(super) fn has_record(&self, offset: u64, len: u64) -> bool {
        let Some(end) = range_end(offset, len) else {
            return false;
        };
        let state = self.state.lock().expect("lock poisoned");
        state
            .map
            .records
            .get(&end)
            .is_some_and(|record| record.offset == offset && record.len == len)
    }

    pub(super) fn try_reserve_release(
        &self,
        offset: u64,
        len: u64,
    ) -> Option<LockReleaseReservation> {
        let end = range_end(offset, len)?;
        let mut state = self.state.lock().expect("lock poisoned");
        let record = state.map.records.get_mut(&end)?;
        if record.offset != offset
            || record.len != len
            || record.pending_acquisitions != 0
            || !record.try_reserve_release()
        {
            return None;
        }

        // Keep the held count unchanged until the driver reports unlock
        // success.
        Some(LockReleaseReservation {
            owner: self.clone(),
            info: Some(ReservationInfo {
                end,
                offset,
                len,
                exclusive: false,
            }),
        })
    }

    #[cfg(test)]
    fn snapshot(&self) -> LockMap {
        self.state.lock().expect("lock poisoned").map.clone()
    }

    #[cfg(test)]
    pub(super) fn test_state_at(&self, end: u64) -> Option<(usize, bool, usize, bool)> {
        self.state
            .lock()
            .expect("lock poisoned")
            .map
            .records
            .get(&end)
            .map(|record| {
                (
                    record.count,
                    record.exclusive,
                    record.pending_acquisitions,
                    record.release_pending,
                )
            })
    }
}

impl LockReservation {
    /// Returns the token for the future that waits for this acquisition.
    pub(super) fn waiter(&self) -> Option<LockWaiter> {
        Some(LockWaiter {
            owner: self.owner.clone(),
            info: self.info?,
            caller: self.caller.clone(),
            delivered: false,
        })
    }

    pub(super) fn complete(&mut self, succeeded: bool) -> bool {
        let Some(reservation) = self.info else {
            return false;
        };
        if !self.record_completion(succeeded) {
            return false;
        }
        if succeeded && self.caller.swap(LOCK_ACQUIRED, Ordering::AcqRel) == CALLER_DROPPED {
            self.owner.release_abandoned(reservation);
        }
        true
    }

    fn record_completion(&mut self, succeeded: bool) -> bool {
        let Some(reservation) = self.info.take() else {
            return false;
        };

        let mut state = self.owner.state.lock().expect("lock poisoned");
        let Some(record) = state.map.records.get_mut(&reservation.end) else {
            return false;
        };
        if record.offset != reservation.offset || record.len != reservation.len {
            return false;
        }

        record.pending_acquisitions -= 1;
        // Only the native operation's reported outcome may undo its
        // reservation.
        if !succeeded {
            record.count -= 1;
            if reservation.exclusive {
                record.exclusive = false;
            }
        }
        state.settle(reservation.end);

        true
    }
}

#[derive(Debug)]
pub(super) struct LockReleaseReservation {
    owner: SharedLockMap,
    info: Option<ReservationInfo>,
}

impl LockReleaseReservation {
    // The native range is not locked, so no acquisition of it remains.
    pub(super) fn complete_not_locked(&mut self) -> bool {
        let Some(reservation) = self.info.take() else {
            return false;
        };

        let mut state = self.owner.state.lock().expect("lock poisoned");
        let Some(record) = state.map.records.get(&reservation.end) else {
            return false;
        };
        if record.offset != reservation.offset || record.len != reservation.len {
            return false;
        }
        state.map.records.remove(&reservation.end);
        true
    }

    pub(super) fn complete(&mut self, succeeded: bool) -> bool {
        let Some(reservation) = self.info.take() else {
            return false;
        };

        let mut state = self.owner.state.lock().expect("lock poisoned");
        let Some(record) = state.map.records.get_mut(&reservation.end) else {
            return false;
        };
        if record.offset != reservation.offset || record.len != reservation.len {
            return false;
        }

        record.finish_release(succeeded);
        state.settle(reservation.end);
        true
    }
}

// Returns the offset of the last byte, so that a range can end at u64::MAX.
fn range_end(offset: u64, len: u64) -> Option<u64> {
    if len == 0 {
        None
    } else {
        offset.checked_add(len - 1)
    }
}

impl LockRecord {
    fn new(offset: u64, len: u64, exclusive: bool) -> Self {
        Self {
            offset,
            len,
            count: 1,
            exclusive,
            pending_acquisitions: 0,
            release_pending: false,
            owed_unlocks: 0,
        }
    }

    fn try_acquire(&mut self, exclusive: bool) -> bool {
        if self.count == 0 || exclusive {
            return false;
        }

        let Some(count) = self.count.checked_add(1) else {
            return false;
        };
        self.count = count;
        true
    }

    fn try_reserve_release(&mut self) -> bool {
        if self.release_pending {
            return false;
        }
        self.release_pending = true;
        true
    }

    fn finish_release(&mut self, succeeded: bool) {
        self.release_pending = false;
        if succeeded {
            self.count -= 1;
            self.exclusive = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_continues_after_an_unlock_error_for_every_held_count() {
        let mut map = LockMap::default();
        assert!(map.try_acquire(5, 4, true));
        assert!(map.try_acquire(5, 4, false));
        assert!(map.try_acquire(20, 2, false));

        let mut attempts = Vec::new();
        clear_locks(&map, |offset, len| {
            attempts.push((offset, len));
            if attempts.len() == 1 {
                Err(io::Error::other("controlled cleanup failure"))
            } else {
                Ok(())
            }
        });

        assert_eq!(attempts, [(5, 4), (5, 4), (20, 2)]);
    }

    #[test]
    fn range_may_end_at_the_last_byte_offset() {
        let mut map = LockMap::default();
        assert!(map.try_acquire(u64::MAX - 9, 10, true));
        assert!(!map.try_acquire(u64::MAX, 1, false));
        assert!(!map.try_acquire(u64::MAX - 10, 2, false));
        assert!(map.try_acquire(u64::MAX - 10, 1, false));
    }

    #[test]
    fn out_of_order_reservation_completions_preserve_successful_modes() {
        for exclusive_succeeded in [false, true] {
            for shared_succeeded in [false, true] {
                for shared_completes_first in [false, true] {
                    let owner = SharedLockMap::default();
                    let mut exclusive = owner.try_reserve(4, 8, true).unwrap();
                    let mut shared = owner.try_reserve(4, 8, false).unwrap();

                    if shared_completes_first {
                        assert!(shared.complete(shared_succeeded));
                        assert!(exclusive.complete(exclusive_succeeded));
                    } else {
                        assert!(exclusive.complete(exclusive_succeeded));
                        assert!(shared.complete(shared_succeeded));
                    }

                    let map = owner.snapshot();
                    match (exclusive_succeeded, shared_succeeded) {
                        (false, false) => assert!(map.records.is_empty()),
                        (true, false) => {
                            let record = &map.records[&11];
                            assert_eq!(record.count, 1);
                            assert!(record.exclusive);
                        }
                        (false, true) => {
                            let record = &map.records[&11];
                            assert_eq!(record.count, 1);
                            assert!(!record.exclusive);
                        }
                        (true, true) => {
                            let record = &map.records[&11];
                            assert_eq!(record.count, 2);
                            assert!(record.exclusive);
                        }
                    }

                    let completed = owner.snapshot();
                    assert!(!exclusive.complete(!exclusive_succeeded));
                    assert!(!shared.complete(!shared_succeeded));
                    assert_eq!(owner.snapshot(), completed);
                }
            }
        }
    }

    #[test]
    fn competing_exclusive_reservations_are_atomic_across_clones() {
        let owner = SharedLockMap::default();
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let (sender, receiver) = std::sync::mpsc::channel();

        let mut threads = Vec::new();
        for clone in [owner.clone(), owner.clone()] {
            let barrier = barrier.clone();
            let sender = sender.clone();
            threads.push(std::thread::spawn(move || {
                barrier.wait();
                let reservation = clone.try_reserve(4, 8, true);
                sender.send(reservation).unwrap();
            }));
        }
        drop(sender);
        barrier.wait();

        let reservations = [
            receiver
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap(),
            receiver
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap(),
        ];
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(reservations.iter().filter(|item| item.is_some()).count(), 1);
        let mut reservation = reservations.into_iter().flatten().next().unwrap();
        assert!(reservation.complete(false));
        assert!(owner.snapshot().records.is_empty());
    }
}
