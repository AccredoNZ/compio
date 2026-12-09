use std::{
    collections::BTreeMap,
    io,
    os::windows::io::AsRawHandle,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU8, Ordering},
    },
};

use windows_sys::Win32::{
    Foundation::{ERROR_BUSY, ERROR_LOCK_VIOLATION, ERROR_NOT_LOCKED},
    Storage::FileSystem::UnlockFileEx,
    System::IO::OVERLAPPED,
};

#[derive(Clone, Debug, Eq, PartialEq)]
struct LockRecord {
    offset: u64,
    len: u64,
    count: usize,
    exclusive: bool,
    pending_acquisitions: usize,
    release_pending: bool,
    // Windows releases the exclusive acquisition before any shared ones.
    exclusive_owed: bool,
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
        if let Some((_, record)) = self.records.range_mut(offset..).next() {
            if record.matches_range(offset, len) {
                return record.try_acquire(exclusive);
            }
            if record.offset <= end {
                return false;
            }
        }
        self.records
            .insert(end, LockRecord::new(offset, len, exclusive));
        true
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
    cleanup_file: Option<Arc<std::fs::File>>,
}

#[cfg(test)]
std::thread_local! {
    pub(super) static CLEANUP_ERROR: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
    pub(super) static AFTER_CLEANUP_UNLOCK: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

impl SharedLockMap {
    fn settle<'a>(
        &'a self,
        mut state: MutexGuard<'a, LockState>,
        end: u64,
    ) -> io::Result<MutexGuard<'a, LockState>> {
        while let Some(record) = state.map.records.get_mut(&end) {
            if record.count == 0 {
                state.map.records.remove(&end);
                break;
            }
            let Some((offset, len)) = record.begin_cleanup() else {
                break;
            };
            let file = state.cleanup_file.as_ref().expect("cleanup handle").clone();
            drop(state);
            let result = unlock_best_effort(&file, offset, len);
            #[cfg(test)]
            if let Some(after_unlock) = AFTER_CLEANUP_UNLOCK.take() {
                after_unlock();
            }
            state = self.state.lock().expect("lock poisoned");
            let record = state
                .map
                .records
                .get_mut(&end)
                .expect("reserved cleanup range");
            match result {
                Ok(()) => {
                    record.owed_unlocks -= 1;
                    record.exclusive_owed = false;
                    record.finish_release(true);
                }
                Err(error) if error.raw_os_error() == Some(ERROR_NOT_LOCKED as _) => {
                    state.map.records.remove(&end);
                    break;
                }
                Err(error) => {
                    record.cleanup_failed();
                    return Err(error);
                }
            }
        }
        Ok(state)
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
            // Cleanup is best effort. If unlocking fails, the range may stay
            // locked until the last duplicate handle closes.
            let _ = unlock(record.offset, record.len);
        }
    }
}

fn unlock_best_effort(file: &std::fs::File, offset: u64, len: u64) -> io::Result<()> {
    #[cfg(test)]
    if let Some(error) = CLEANUP_ERROR.get() {
        return Err(io::Error::from_raw_os_error(error));
    }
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
        Err(io::Error::last_os_error())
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
const LOCK_DELIVERED: u8 = 3;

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
        if self.caller.swap(LOCK_DELIVERED, Ordering::AcqRel) == LOCK_ACQUIRED {
            self.owner.finish_acquisition(self.info);
        }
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
    fn finish_acquisition(&self, reservation: ReservationInfo) {
        let mut state = self.state.lock().expect("lock poisoned");
        let record = state
            .map
            .records
            .get_mut(&reservation.end)
            .expect("acquisition record");
        record.pending_acquisitions -= 1;
        drop(self.settle(state, reservation.end));
    }

    pub(super) fn try_reserve(
        &self,
        offset: u64,
        len: u64,
        exclusive: bool,
    ) -> io::Result<(LockReservation, LockWaiter)> {
        let mut state = self.state.lock().expect("lock poisoned");
        let conflict = || io::Error::from_raw_os_error(ERROR_LOCK_VIOLATION as _);
        let end = range_end(offset, len).ok_or_else(conflict)?;

        while let Some((&candidate, record)) = state.map.records.range(offset..).next() {
            if record.offset > end || record.owed_unlocks == 0 {
                break;
            }
            state = self.settle(state, candidate)?;
            if state.map.records.contains_key(&candidate) {
                break;
            }
        }

        if state.map.records.get(&end).is_some_and(|record| {
            record.offset == offset
                && record.len == len
                && (record.release_pending || record.exclusive_owed)
        }) {
            return Err(conflict());
        }

        if !state.map.try_acquire(offset, len, exclusive) {
            return Err(conflict());
        }
        state
            .map
            .records
            .get_mut(&end)
            .expect("successful acquisition reservation has a record")
            .pending_acquisitions += 1;

        let info = ReservationInfo {
            end,
            offset,
            len,
            exclusive,
        };
        let caller = Arc::new(AtomicU8::new(CALLER_WAITING));
        Ok((
            LockReservation {
                owner: self.clone(),
                info: Some(info),
                caller: caller.clone(),
            },
            LockWaiter {
                owner: self.clone(),
                info,
                caller,
                delivered: false,
            },
        ))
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
        record.pending_acquisitions -= 1;
        record.owed_unlocks += 1;
        record.exclusive_owed |= reservation.exclusive;
        drop(self.settle(state, reservation.end));
    }

    pub(super) fn ensure_cleanup_file(
        &self,
        make_file: impl FnOnce() -> io::Result<std::fs::File>,
    ) -> io::Result<()> {
        let mut state = self.state.lock().expect("lock poisoned");
        if state.cleanup_file.is_none() {
            state.cleanup_file = Some(Arc::new(make_file()?));
        }
        Ok(())
    }

    pub(super) fn try_reserve_release(
        &self,
        offset: u64,
        len: u64,
    ) -> io::Result<LockReleaseReservation> {
        let not_locked = || io::Error::from_raw_os_error(ERROR_NOT_LOCKED as _);
        let end = range_end(offset, len).ok_or_else(not_locked)?;
        let state = self.state.lock().expect("lock poisoned");
        let record = state.map.records.get(&end).ok_or_else(not_locked)?;
        if !record.matches_range(offset, len) {
            return Err(not_locked());
        }
        let mut state = self.settle(state, end)?;
        let record = state.map.records.get_mut(&end).ok_or_else(not_locked)?;
        if !record.try_reserve_release() {
            return Err(io::Error::from_raw_os_error(ERROR_BUSY as _));
        }

        // Keep the held count unchanged until the driver reports unlock
        // success.
        Ok(LockReleaseReservation {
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
    pub(super) fn complete(&mut self, succeeded: bool) -> bool {
        let Some(reservation) = self.info.take() else {
            return false;
        };
        if !self.record_completion(reservation, succeeded) {
            return false;
        }
        if succeeded && self.caller.swap(LOCK_ACQUIRED, Ordering::AcqRel) == CALLER_DROPPED {
            self.owner.release_abandoned(reservation);
        }
        true
    }

    fn record_completion(&self, reservation: ReservationInfo, succeeded: bool) -> bool {
        let mut state = self.owner.state.lock().expect("lock poisoned");
        let Some(record) = state.map.records.get_mut(&reservation.end) else {
            return false;
        };
        if record.offset != reservation.offset || record.len != reservation.len {
            return false;
        }

        // Only the native operation's reported outcome may undo its
        // reservation.
        if !succeeded {
            record.pending_acquisitions -= 1;
            record.count -= 1;
            if reservation.exclusive {
                record.exclusive = false;
            }
        }
        drop(self.owner.settle(state, reservation.end));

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
        drop(self.owner.settle(state, reservation.end));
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
            exclusive_owed: false,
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

    fn matches_range(&self, offset: u64, len: u64) -> bool {
        self.offset == offset && self.len == len
    }

    fn begin_cleanup(&mut self) -> Option<(u64, u64)> {
        if self.pending_acquisitions != 0
            || self.release_pending
            || self.owed_unlocks == 0
            || (self.exclusive && !self.exclusive_owed)
        {
            return None;
        }
        self.release_pending = true;
        Some((self.offset, self.len))
    }

    fn cleanup_failed(&mut self) {
        self.release_pending = false;
    }

    fn try_reserve_release(&mut self) -> bool {
        if self.exclusive_owed
            || self.count == self.owed_unlocks
            || self.pending_acquisitions != 0
            || self.release_pending
        {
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
                    let (mut exclusive, exclusive_waiter) = owner.try_reserve(4, 8, true).unwrap();
                    let (mut shared, shared_waiter) = owner.try_reserve(4, 8, false).unwrap();

                    if shared_completes_first {
                        assert!(shared.complete(shared_succeeded));
                        assert!(exclusive.complete(exclusive_succeeded));
                    } else {
                        assert!(exclusive.complete(exclusive_succeeded));
                        assert!(shared.complete(shared_succeeded));
                    }

                    exclusive_waiter.delivered();
                    shared_waiter.delivered();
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
        assert_eq!(reservations.iter().filter(|item| item.is_ok()).count(), 1);
        let (mut reservation, _waiter) = reservations.into_iter().flatten().next().unwrap();
        assert!(reservation.complete(false));
        assert!(owner.snapshot().records.is_empty());
    }
}
