use std::{future::Future, io, mem::ManuallyDrop, path::Path};
#[cfg(windows)]
use std::{
    os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, RawHandle},
    ptr::NonNull,
    task::Poll,
};

use compio_buf::{BufResult, IntoInner, IoBuf, IoBufMut};
#[cfg(unix)]
use compio_driver::impl_raw_fd;
#[cfg(unix)]
use compio_driver::op::FileStat;
#[cfg(windows)]
use compio_driver::{
    AsRawFd, Extra, OpCode, OpType, RawFd, SharedFd,
    op::{TryLockFile, UnlockFile},
};
use compio_driver::{
    BufferRef, ResultTakeBuffer, ToSharedFd,
    op::{BufResultExt, CloseFile, ReadAt, ReadManagedAt, Sync, WriteAt},
};
use compio_io::{AsyncReadAt, AsyncReadManagedAt, AsyncWriteAt, util::Splittable};
use compio_runtime::{Runtime, fd::AsyncFd};
#[cfg(windows)]
use windows_sys::Win32::{
    Foundation::{ERROR_BUSY, ERROR_LOCK_VIOLATION, ERROR_NOT_LOCKED},
    System::IO::OVERLAPPED,
};
#[cfg(all(unix, not(solarish)))]
use {
    compio_buf::{IoVectoredBuf, IoVectoredBufMut},
    compio_driver::op::{ReadVectoredAt, WriteVectoredAt},
};

use crate::{Metadata, OpenOptions, Permissions};

/// A reference to an open file on the filesystem.
///
/// An instance of a `File` can be read and/or written depending on what options
/// it was opened with. The `File` type provides **positional** read and write
/// operations. The file does not maintain an internal cursor. The caller is
/// required to specify an offset when issuing an operation.
///
///
/// If you'd like to use methods from [`AsyncRead`](`compio_io::AsyncRead`) or
/// [`AsyncWrite`](`compio_io::AsyncWrite`) traits, you can wrap `File` with
/// [`std::io::Cursor`].
///
/// # Examples
/// ```no_run
/// // Most users depend on the `compio` crate rather than on the sub-crates
/// // directly. In that case, import these as `compio::fs::File`,
/// // `compio::buf::BufResult` and `compio::io::AsyncReadExt` instead.
/// use std::io::Cursor;
///
/// use compio_buf::BufResult;
/// use compio_fs::File;
/// use compio_io::AsyncReadExt;
///
/// # compio_runtime::Runtime::new().unwrap().block_on(async {
/// let file = File::open("foo.txt").await?;
/// let mut cursor = Cursor::new(file);
///
/// let int = cursor.read_u32().await?;
/// let float = cursor.read_f32().await?;
///
/// let string = String::new();
/// let BufResult(result, string) = cursor.read_to_string(string).await;
///
/// let buf = vec![0; 1024];
/// let BufResult(result, buf) = cursor.read_exact(buf).await;
/// # std::io::Result::Ok(()) });
/// ```
#[derive(Debug, Clone)]
pub struct File {
    pub(crate) inner: AsyncFd<std::fs::File>,
    #[cfg(windows)]
    locks: crate::locks::SharedLockMap,
}

impl File {
    pub(crate) fn from_std(file: std::fs::File) -> io::Result<Self> {
        Ok(Self {
            inner: AsyncFd::new(file)?,
            #[cfg(windows)]
            locks: crate::locks::SharedLockMap::default(),
        })
    }

    /// Attempts to acquire a shared lock on a byte range without waiting.
    ///
    /// The range must have nonzero length and the offset of its last byte must
    /// fit in `u64`.
    /// Dropping this future before its first poll has no effect. If the future
    /// is dropped before it returns and the operating system then grants the
    /// lock, the lock is released again. The one exception is a shared lock
    /// on a range that this `File` and its clones hold exclusively: it is
    /// released when the exclusive lock is released or fails.
    /// Exact shared ranges may nest, including after an exclusive acquisition
    /// through this `File` and its clones. Other overlapping ranges fail
    /// immediately.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] for an empty or overflowing
    /// range, and preserves operating-system errors including lock conflicts.
    #[cfg(windows)]
    pub async fn try_lock_shared(&self, offset: u64, len: u64) -> io::Result<()> {
        self.try_lock(offset, len, false).await
    }

    /// Attempts to acquire an exclusive lock on a byte range without waiting.
    ///
    /// The range must have nonzero length and the offset of its last byte must
    /// fit in `u64`.
    /// Dropping this future before its first poll has no effect. If the future
    /// is dropped before it returns and the operating system then grants the
    /// lock, the lock is released again.
    /// Any overlapping range already held through this `File` and its clones
    /// fails immediately.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] for an empty or overflowing
    /// range, and preserves operating-system errors including lock conflicts.
    #[cfg(windows)]
    pub async fn try_lock_exclusive(&self, offset: u64, len: u64) -> io::Result<()> {
        self.try_lock(offset, len, true).await
    }

    #[cfg(windows)]
    async fn try_lock(&self, offset: u64, len: u64, exclusive: bool) -> io::Result<()> {
        if len == 0 || offset.checked_add(len - 1).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "byte range must be nonempty and fit in u64",
            ));
        }
        let mut waiter = None;
        let submit = Runtime::with_current(|runtime| {
            self.locks.ensure_cleanup_file(|| {
                self.as_handle()
                    .try_clone_to_owned()
                    .map(std::fs::File::from)
            })?;
            let Some(reservation) = self.locks.try_reserve(offset, len, exclusive) else {
                // The same error as a conflict with another handle.
                return Err(io::Error::from_raw_os_error(ERROR_LOCK_VIOLATION as _));
            };
            waiter = reservation.waiter();
            let fd = self.to_shared_fd();
            let handle = fd.as_raw_fd();
            // Keep the reservation in the submitted operation: dropping the
            // public future only requests cancellation, so only completion can
            // establish whether the native lock was acquired. The waiter tells
            // that completion whether this future still exists.
            let op = TryLockFileOp {
                inner: TryLockFile::new(fd, offset, len, exclusive),
                reservation: Some(reservation),
                handle,
            };
            Ok(runtime.submit(op))
        })?;
        let result = submit.await.0.map(|_| ());
        if let Some(waiter) = waiter {
            waiter.delivered();
        }
        result
    }

    /// Releases one acquisition of an exact byte range held through this
    /// `File` and its clones.
    ///
    /// Shared acquisitions are released one at a time. An exclusive acquisition
    /// is released before any shared acquisitions of the same range. If the
    /// future is dropped after submission, the held state is updated only when
    /// the driver reports successful completion.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] for an empty or overflowing
    /// range, `ERROR_NOT_LOCKED` if the exact range is not held through this
    /// `File` and its clones, `ERROR_BUSY` if the range has a lock or unlock
    /// operation in flight, and preserves operating-system errors. An
    /// `ERROR_NOT_LOCKED` error from the operating system also removes every
    /// acquisition of the range, because the operating system no longer holds
    /// it.
    #[cfg(windows)]
    pub async fn unlock(&self, offset: u64, len: u64) -> io::Result<()> {
        if len == 0 || offset.checked_add(len - 1).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "byte range must be nonempty and fit in u64",
            ));
        }
        let submit = Runtime::with_current(|runtime| {
            let Some(reservation) = self.locks.try_reserve_release(offset, len) else {
                if !self.locks.has_record(offset, len) {
                    return Err(io::Error::from_raw_os_error(ERROR_NOT_LOCKED as _));
                }
                return Err(io::Error::from_raw_os_error(ERROR_BUSY as _));
            };
            let fd = self.to_shared_fd();
            let handle = fd.as_raw_fd();
            let op = UnlockFileOp {
                inner: UnlockFile::new(fd, offset, len),
                reservation: Some(reservation),
                handle,
            };
            Ok(runtime.submit(op))
        })?;
        submit.await.0.map(|_| ())
    }

    /// Attempts to open a file in read-only mode.
    ///
    /// See the [`OpenOptions::open`] method for more details.
    pub async fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        OpenOptions::new().read(true).open(path).await
    }

    /// Opens a file in write-only mode.
    ///
    /// This function will create a file if it does not exist,
    /// and will truncate it if it does.
    ///
    /// See the [`OpenOptions::open`] function for more details.
    pub async fn create(path: impl AsRef<Path>) -> io::Result<Self> {
        OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)
            .await
    }

    /// Close the file. If the returned future is dropped before polling, the
    /// file won't be closed.
    ///
    /// As [`File`] is clonable, users can call `close` on a clone, but the
    /// future will never complete until all clones are dropped. Some
    /// operations may keep a strong reference to the file, so the future
    /// may never complete if there are pending operations.
    ///
    /// It's OK to drop the [`File`] directly without calling `close`, but the
    /// file may not be closed immediately.
    pub fn close(self) -> impl Future<Output = io::Result<()>> {
        // Make sure that fd won't be dropped after `close` called.
        // Users may call this method and drop the future immediately. In that
        // way `close` should be cancelled.
        let this = ManuallyDrop::new(self);
        async move {
            let fd = ManuallyDrop::into_inner(this)
                .inner
                .into_inner()
                .take()
                .await;
            if let Some(fd) = fd {
                let op = CloseFile::new(fd.into());
                compio_runtime::submit(op).await.0?;
            }
            Ok(())
        }
    }

    /// Queries metadata about the underlying file.
    #[cfg(windows)]
    pub async fn metadata(&self) -> io::Result<Metadata> {
        crate::spawn_blocking_with(self.to_shared_fd(), |file| {
            file.metadata().map(Metadata::from_std)
        })
        .await
    }

    #[cfg(windows)]
    /// Truncates or extends the underlying file, updating the size of this file
    /// to become `size`.
    pub async fn set_len(&self, size: u64) -> io::Result<()> {
        crate::spawn_blocking_with(self.to_shared_fd(), move |file| file.set_len(size)).await
    }

    #[cfg(unix)]
    /// Truncates or extends the underlying file, updating the size of this file
    /// to become `size`.
    ///
    /// NOTE: On Linux kernel <= 6.9 or when io uring is disabled, the operation
    /// will be offloaded to the separate blocking thread
    pub async fn set_len(&self, size: u64) -> io::Result<()> {
        use compio_driver::op::TruncateFile;

        let op = TruncateFile::new(self.to_shared_fd(), size);
        compio_runtime::submit(op).await.0.map(|_| ())
    }

    /// Queries metadata about the underlying file.
    #[cfg(unix)]
    pub async fn metadata(&self) -> io::Result<Metadata> {
        let op = FileStat::new(self.to_shared_fd());
        let BufResult(res, op) = compio_runtime::submit(op).await;
        res.map(|_| Metadata::from_attr(op.into_inner()))
    }

    /// Reads an extended attribute from this open file, with `fgetxattr`
    /// semantics.
    ///
    /// The file descriptor identifies the object; no pathname is resolved
    /// again. In particular, this does not read attributes from a symbolic
    /// link itself.
    ///
    /// The value is written from the start of `buffer`, using its full
    /// capacity. On success, the result is the value's length and the
    /// buffer's initialized length advances to at least that length. With
    /// zero capacity, only the required length is returned and the buffer
    /// remains empty. The attribute may change between a sizing query and a
    /// subsequent read.
    ///
    /// A missing attribute returns `ENODATA`; insufficient nonzero capacity
    /// returns `ERANGE`. Other OS errors are preserved. A name containing a NUL
    /// byte returns [`io::ErrorKind::InvalidInput`]. Errors return the original
    /// buffer without advancing its initialized length.
    ///
    /// The submitted operation owns the name and buffer and holds a reference
    /// to the file descriptor until completion, even if this future is
    /// dropped. Cancellation does not return the buffer to the caller.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub async fn get_xattr<T: IoBufMut>(
        &self,
        name: impl AsRef<std::ffi::OsStr>,
        buffer: T,
    ) -> BufResult<usize, T> {
        use std::{ffi::CString, os::unix::ffi::OsStrExt};

        use compio_buf::{IoBufMutExt, buf_try};
        use compio_driver::op::FGetXattr;

        let (name, mut buffer) = buf_try!(
            CString::new(name.as_ref().as_bytes()).map_err(io::Error::from),
            buffer
        );
        let query_size = buffer.buf_capacity() == 0;
        let op = FGetXattr::new(self.to_shared_fd(), name, buffer);
        let res = compio_runtime::submit(op).await.into_inner();
        if query_size {
            res
        } else {
            // SAFETY: A successful nonzero-capacity fgetxattr initializes
            // exactly the returned byte count, bounded by the
            // supplied buffer capacity. Size-only queries are
            // excluded because they do not write bytes.
            unsafe { res.map_advanced() }
        }
    }

    /// Changes the permissions on the underlying file.
    #[cfg(windows)]
    pub async fn set_permissions(&self, perm: Permissions) -> io::Result<()> {
        crate::spawn_blocking_with(self.to_shared_fd(), move |file| {
            if let Some(p) = perm.0.original {
                file.set_permissions(p)
            } else {
                let mut p = file.metadata()?.permissions();
                p.set_readonly(perm.readonly());
                file.set_permissions(p)
            }
        })
        .await
    }

    /// Changes the permissions on the underlying file.
    #[cfg(unix)]
    pub async fn set_permissions(&self, perm: Permissions) -> io::Result<()> {
        crate::spawn_blocking_with(self.to_shared_fd(), |file| file.set_permissions(perm.0)).await
    }

    async fn sync_impl(&self, datasync: bool) -> io::Result<()> {
        let op = Sync::new(self.to_shared_fd(), datasync);
        compio_runtime::submit(op).await.0?;
        Ok(())
    }

    /// Attempts to sync all OS-internal metadata to disk.
    ///
    /// This function will attempt to ensure that all in-memory data reaches the
    /// filesystem before returning.
    pub async fn sync_all(&self) -> io::Result<()> {
        self.sync_impl(false).await
    }

    /// This function is similar to [`sync_all`], except that it might not
    /// synchronize file metadata to the filesystem.
    ///
    /// This is intended for use cases that must synchronize content, but don't
    /// need the metadata on disk. The goal of this method is to reduce disk
    /// operations.
    ///
    /// Note that some platforms may simply implement this in terms of
    /// [`sync_all`].
    ///
    /// [`sync_all`]: File::sync_all
    pub async fn sync_data(&self) -> io::Result<()> {
        self.sync_impl(true).await
    }
}

impl AsyncReadAt for File {
    async fn read_at<T: IoBufMut>(&self, buffer: T, pos: u64) -> BufResult<usize, T> {
        let fd = self.inner.to_shared_fd();
        let op = ReadAt::new(fd, pos, buffer);
        let res = compio_runtime::submit(op).await.into_inner();
        unsafe { res.map_advanced() }
    }

    #[cfg(all(unix, not(solarish)))]
    async fn read_vectored_at<T: IoVectoredBufMut>(
        &self,
        buffer: T,
        pos: u64,
    ) -> BufResult<usize, T> {
        use compio_driver::op::VecBufResultExt;

        let fd = self.inner.to_shared_fd();
        let op = ReadVectoredAt::new(fd, pos, buffer);
        let res = compio_runtime::submit(op).await.into_inner();
        unsafe { res.map_vec_advanced() }
    }
}

impl AsyncReadManagedAt for File {
    type Buffer = BufferRef;

    async fn read_managed_at(&self, len: usize, pos: u64) -> io::Result<Option<Self::Buffer>> {
        let fd = self.inner.to_shared_fd();
        let res = Runtime::with_current(|rt| {
            let buffer_pool = rt.buffer_pool()?;
            let op = ReadManagedAt::new(fd, pos, &buffer_pool, len)?;
            io::Result::Ok(rt.submit(op))
        })?
        .await;
        unsafe { res.take_buffer() }
    }
}

impl AsyncWriteAt for File {
    #[inline]
    async fn write_at<T: IoBuf>(&mut self, buf: T, pos: u64) -> BufResult<usize, T> {
        (&*self).write_at(buf, pos).await
    }

    #[cfg(all(unix, not(solarish)))]
    #[inline]
    async fn write_vectored_at<T: IoVectoredBuf>(
        &mut self,
        buf: T,
        pos: u64,
    ) -> BufResult<usize, T> {
        (&*self).write_vectored_at(buf, pos).await
    }
}

impl AsyncWriteAt for &File {
    async fn write_at<T: IoBuf>(&mut self, buffer: T, pos: u64) -> BufResult<usize, T> {
        let fd = self.inner.to_shared_fd();
        let op = WriteAt::new(fd, pos, buffer);
        compio_runtime::submit(op).await.into_inner()
    }

    #[cfg(all(unix, not(solarish)))]
    async fn write_vectored_at<T: IoVectoredBuf>(
        &mut self,
        buffer: T,
        pos: u64,
    ) -> BufResult<usize, T> {
        let fd = self.inner.to_shared_fd();
        let op = WriteVectoredAt::new(fd, pos, buffer);
        compio_runtime::submit(op).await.into_inner()
    }
}

impl Splittable for File {
    type ReadHalf = File;
    type WriteHalf = File;

    fn split(self) -> (Self::ReadHalf, Self::WriteHalf) {
        (self.clone(), self)
    }
}

impl Splittable for &File {
    type ReadHalf = File;
    type WriteHalf = File;

    fn split(self) -> (Self::ReadHalf, Self::WriteHalf) {
        (self.clone(), self.clone())
    }
}

impl Splittable for &mut File {
    type ReadHalf = File;
    type WriteHalf = File;

    fn split(self) -> (Self::ReadHalf, Self::WriteHalf) {
        (self.clone(), self.clone())
    }
}

#[cfg(unix)]
impl_raw_fd!(File, std::fs::File, inner, file);

#[cfg(windows)]
// SAFETY: the driver retains the pinned operation and its control until
// completion.
unsafe impl OpCode for TryLockFileOp {
    type Control = LockOpControl;

    unsafe fn init(&mut self, control: &mut Self::Control) {
        control.handle = Some(self.handle);
        control.reservation = self.reservation.take().map(LockOpReservation::Acquisition);
    }

    fn op_type(&self, control: &Self::Control) -> OpType {
        self.inner.op_type(&control.inner)
    }

    unsafe fn operate(
        &mut self,
        control: &mut Self::Control,
        overlapped: *mut OVERLAPPED,
    ) -> Poll<io::Result<usize>> {
        control.overlapped = NonNull::new(overlapped);
        control.completion = LockOpCompletion::Pending;
        // SAFETY: the inner operation retains its fd and the driver retains
        // this OVERLAPPED storage until completion.
        let result = unsafe { self.inner.operate(&mut control.inner, overlapped) };
        if let Poll::Ready(result) = &result {
            control.completion = LockOpCompletion::Ready(result.is_ok().into());
        }
        result
    }

    fn cancel(
        &mut self,
        control: &mut Self::Control,
        overlapped: *mut OVERLAPPED,
    ) -> io::Result<()> {
        self.inner.cancel(&mut control.inner, overlapped)
    }

    unsafe fn set_result(
        &mut self,
        control: &mut Self::Control,
        result: &io::Result<usize>,
        extra: &Extra,
    ) {
        // SAFETY: the result and extra are delivered by the runtime for this
        // wrapped operation, matching the driver's OpCode contract.
        unsafe { self.inner.set_result(&mut control.inner, result, extra) };
        control.complete(result.is_ok().into());
    }
}

#[cfg(windows)]
// SAFETY: the driver retains the pinned operation and its control until
// completion.
unsafe impl OpCode for UnlockFileOp {
    type Control = LockOpControl;

    unsafe fn init(&mut self, control: &mut Self::Control) {
        control.handle = Some(self.handle);
        control.reservation = self.reservation.take().map(LockOpReservation::Release);
    }

    fn op_type(&self, control: &Self::Control) -> OpType {
        self.inner.op_type(&control.inner)
    }

    unsafe fn operate(
        &mut self,
        control: &mut Self::Control,
        overlapped: *mut OVERLAPPED,
    ) -> Poll<io::Result<usize>> {
        control.overlapped = NonNull::new(overlapped);
        control.completion = LockOpCompletion::Pending;
        // SAFETY: the inner operation retains its fd and the driver retains
        // this OVERLAPPED storage until completion.
        let result = unsafe { self.inner.operate(&mut control.inner, overlapped) };
        if let Poll::Ready(result) = &result {
            control.completion = LockOpCompletion::Ready(unlock_released(result));
        }
        result
    }

    fn cancel(
        &mut self,
        control: &mut Self::Control,
        overlapped: *mut OVERLAPPED,
    ) -> io::Result<()> {
        self.inner.cancel(&mut control.inner, overlapped)
    }

    unsafe fn set_result(
        &mut self,
        control: &mut Self::Control,
        result: &io::Result<usize>,
        extra: &Extra,
    ) {
        // SAFETY: the result and extra are delivered by the runtime for this
        // wrapped operation, matching the driver's OpCode contract.
        unsafe { self.inner.set_result(&mut control.inner, result, extra) };
        control.complete(unlock_released(result));
    }
}

// ERROR_NOT_LOCKED proves that no native lock on the range remains, so the
// whole record is removed.
#[cfg(windows)]
fn unlock_released(result: &io::Result<usize>) -> LockOutcome {
    match result {
        Ok(_) => LockOutcome::Succeeded,
        Err(error) if error.raw_os_error() == Some(ERROR_NOT_LOCKED as _) => LockOutcome::NotLocked,
        Err(_) => LockOutcome::Failed,
    }
}

#[cfg(windows)]
#[derive(Clone, Copy)]
enum LockOutcome {
    Failed,
    Succeeded,
    NotLocked,
}

#[cfg(windows)]
impl From<bool> for LockOutcome {
    fn from(succeeded: bool) -> Self {
        if succeeded {
            Self::Succeeded
        } else {
            Self::Failed
        }
    }
}

#[cfg(windows)]
enum LockOpReservation {
    Acquisition(crate::locks::LockReservation),
    Release(crate::locks::LockReleaseReservation),
}

#[cfg(windows)]
#[derive(Default)]
enum LockOpCompletion {
    #[default]
    Unsubmitted,
    Pending,
    Ready(LockOutcome),
}

#[cfg(windows)]
#[derive(Default)]
struct LockOpControl {
    // This non-owning handle is still alive while the control drops because
    // Carrier drops its control before the inner operation's SharedFd.
    handle: Option<RawFd>,
    overlapped: Option<NonNull<OVERLAPPED>>,
    inner: (),
    completion: LockOpCompletion,
    reservation: Option<LockOpReservation>,
}

#[cfg(windows)]
impl LockOpControl {
    fn complete(&mut self, outcome: LockOutcome) {
        let succeeded = matches!(outcome, LockOutcome::Succeeded);
        match self.reservation.take() {
            Some(LockOpReservation::Acquisition(mut reservation)) => {
                reservation.complete(succeeded);
            }
            Some(LockOpReservation::Release(mut reservation)) => {
                if matches!(outcome, LockOutcome::NotLocked) {
                    reservation.complete_not_locked();
                } else {
                    reservation.complete(succeeded);
                }
            }
            None => {}
        }
        self.handle = None;
        self.overlapped = None;
        self.completion = LockOpCompletion::Unsubmitted;
    }

    fn query_completion(&self) -> Option<LockOutcome> {
        use windows_sys::Win32::{
            Foundation::{ERROR_IO_INCOMPLETE, ERROR_NOT_LOCKED, GetLastError},
            System::IO::GetOverlappedResult,
        };

        let (Some(handle), Some(overlapped)) = (self.handle, self.overlapped) else {
            return None;
        };
        let mut transferred = 0;
        // SAFETY: the driver retains the RawOp and its OVERLAPPED until the
        // terminal completion. Carrier drops this control before the inner
        // operation, so the handle is still open. This call does not wait.
        let result =
            unsafe { GetOverlappedResult(handle, overlapped.as_ptr(), &mut transferred, 0) };
        if result != 0 {
            return Some(LockOutcome::Succeeded);
        }

        // With the same valid handle and completed OVERLAPPED, every error
        // except ERROR_IO_INCOMPLETE is the native operation's terminal error.
        // SAFETY: GetLastError has no pointer or handle preconditions.
        match unsafe { GetLastError() } {
            ERROR_IO_INCOMPLETE => None,
            ERROR_NOT_LOCKED if matches!(self.reservation, Some(LockOpReservation::Release(_))) => {
                Some(LockOutcome::NotLocked)
            }
            _ => Some(LockOutcome::Failed),
        }
    }
}

#[cfg(windows)]
impl Drop for LockOpControl {
    fn drop(&mut self) {
        if self.reservation.is_none() {
            return;
        }
        let succeeded = match self.completion {
            LockOpCompletion::Ready(succeeded) => Some(succeeded),
            LockOpCompletion::Pending => self.query_completion(),
            LockOpCompletion::Unsubmitted => None,
        };
        if let Some(succeeded) = succeeded {
            self.complete(succeeded);
        }
    }
}

#[cfg(windows)]
struct UnlockFileOp {
    inner: UnlockFile<SharedFd<std::fs::File>>,
    reservation: Option<crate::locks::LockReleaseReservation>,
    handle: RawFd,
}

#[cfg(windows)]
struct TryLockFileOp {
    inner: TryLockFile<SharedFd<std::fs::File>>,
    reservation: Option<crate::locks::LockReservation>,
    handle: RawFd,
}

#[cfg(windows)]
impl AsRawFd for File {
    fn as_raw_fd(&self) -> RawFd {
        self.inner.as_raw_fd()
    }
}

#[cfg(windows)]
impl ToSharedFd<std::fs::File> for File {
    fn to_shared_fd(&self) -> SharedFd<std::fs::File> {
        self.inner.to_shared_fd()
    }
}

#[cfg(windows)]
impl FromRawHandle for File {
    unsafe fn from_raw_handle(handle: RawHandle) -> Self {
        Self {
            // SAFETY: the caller guarantees ownership of this raw handle; the
            // AsyncFd conversion preserves that contract.
            inner: unsafe { AsyncFd::from_raw_handle(handle) },
            locks: crate::locks::SharedLockMap::default(),
        }
    }
}

#[cfg(windows)]
impl AsHandle for File {
    fn as_handle(&self) -> BorrowedHandle<'_> {
        self.inner.as_handle()
    }
}

#[cfg(windows)]
impl AsRawHandle for File {
    fn as_raw_handle(&self) -> RawHandle {
        self.inner.as_raw_handle()
    }
}

#[cfg(all(windows, test))]
mod tests {
    use std::{
        cell::Cell,
        future::Future,
        os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
        pin::Pin,
        rc::Rc,
        task::Context,
        time::{Duration, Instant},
    };

    use compio_driver::AsRawFd;
    use windows_sys::Win32::{
        Foundation::WAIT_OBJECT_0,
        System::{
            IO::{GetOverlappedResult, OVERLAPPED, PostQueuedCompletionStatus},
            Threading::{CreateEventW, WaitForSingleObject},
        },
    };

    use super::*;

    // Mirrors the relevant RawOp field order and pins native storage while an
    // operation can still reference it.
    struct CompletionlessOp<O: OpCode> {
        overlapped: OVERLAPPED,
        control: O::Control,
        op: O,
        event: OwnedHandle,
    }

    impl<O: OpCode> CompletionlessOp<O> {
        fn new(op: O) -> Pin<Box<Self>> {
            // SAFETY: null attributes/name request a new unnamed manual-reset
            // event.
            let event = unsafe { CreateEventW(std::ptr::null(), 1, 0, std::ptr::null()) };
            assert!(
                !event.is_null(),
                "CreateEventW failed: {}",
                io::Error::last_os_error()
            );
            // SAFETY: CreateEventW returned a new owned event handle.
            let event = unsafe { OwnedHandle::from_raw_handle(event) };
            // Suppress the IOCP packet because this test consumes the
            // native result directly and intentionally omits set_result.
            let overlapped = OVERLAPPED {
                hEvent: (event.as_raw_handle() as usize | 1) as _,
                ..OVERLAPPED::default()
            };
            let mut submitted = Box::pin(Self {
                overlapped,
                control: O::Control::default(),
                op,
                event,
            });
            // SAFETY: the Box is pinned before init, and remains pinned until
            // the native request has reached a terminal state.
            unsafe {
                let submitted = Pin::get_unchecked_mut(submitted.as_mut());
                O::init(&mut submitted.op, &mut submitted.control);
            }
            submitted
        }

        fn complete_native(mut self: Pin<Box<Self>>, handle: RawFd) -> io::Result<usize> {
            let result = {
                // SAFETY: self is pinned, and remains so until native
                // completion.
                let submitted = unsafe { self.as_mut().get_unchecked_mut() };
                unsafe {
                    submitted.op.operate(
                        &mut submitted.control,
                        std::ptr::addr_of_mut!(submitted.overlapped),
                    )
                }
            };
            match result {
                Poll::Ready(result) => result,
                Poll::Pending => {
                    // SAFETY: the owned event remains alive while self is
                    // pinned.
                    let event = self.as_ref().get_ref().event.as_raw_handle();
                    // The lock operations are non-waiting; the bounded wait
                    // exists only to safely dispose of the native request.
                    let wait = unsafe { WaitForSingleObject(event, 5_000) };
                    if wait != WAIT_OBJECT_0 {
                        // SAFETY: intentionally leak the whole pinned request
                        // (including its OVERLAPPED, fd and event) if native
                        // completion has not been observed.
                        let request = unsafe { Pin::into_inner_unchecked(self) };
                        let _ = Box::leak(request);
                        panic!("native operation did not signal before test timeout");
                    }
                    // SAFETY: the event is signaled, so the request is
                    // terminal; the handle and OVERLAPPED still belong to the
                    // pinned request.
                    let submitted = self.as_ref().get_ref();
                    let mut transferred = 0;
                    // SAFETY: this real native operation owns this OVERLAPPED
                    // and the supplied handle remains open in the pinned test
                    // op.
                    let result = unsafe {
                        GetOverlappedResult(
                            handle as _,
                            std::ptr::addr_of!(submitted.overlapped).cast_mut(),
                            &mut transferred,
                            0,
                        )
                    };
                    if result == 0 {
                        Err(io::Error::last_os_error())
                    } else {
                        Ok(transferred as usize)
                    }
                }
            }
        }
    }

    async fn open_lock_pair() -> (tempfile::NamedTempFile, File, File) {
        let tempfile = tempfile::NamedTempFile::new().unwrap();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(tempfile.path())
            .await
            .unwrap();
        let contender = OpenOptions::new()
            .read(true)
            .write(true)
            .open(tempfile.path())
            .await
            .unwrap();
        // A public acquisition gives the File its cleanup handle.
        file.try_lock_shared(900, 1).await.unwrap();
        (tempfile, file, contender)
    }

    // Completes a real native acquisition for a reservation and returns the
    // waiter that stands for the public future.
    fn acquire_with_waiter(
        file: &File,
        offset: u64,
        exclusive: bool,
        drop_waiter_first: bool,
    ) -> Option<crate::locks::LockWaiter> {
        let reservation = file.locks.try_reserve(offset, 8, exclusive).unwrap();
        let mut waiter = reservation.waiter();
        if drop_waiter_first {
            waiter = None;
        }
        let submitted = CompletionlessOp::new(TryLockFileOp {
            inner: TryLockFile::new(file.to_shared_fd(), offset, 8, exclusive),
            reservation: Some(reservation),
            handle: file.as_raw_fd(),
        });
        submitted.complete_native(file.as_raw_fd()).unwrap();
        waiter
    }

    #[compio_macros::test]
    async fn acquisition_completed_after_future_drop_is_released() {
        let (_tempfile, file, contender) = open_lock_pair().await;

        assert!(acquire_with_waiter(&file, 400, true, true).is_none());

        assert_eq!(file.locks.test_state_at(407), None);
        contender.try_lock_exclusive(400, 8).await.unwrap();
    }

    #[compio_macros::test]
    async fn acquisition_completed_before_future_drop_is_released() {
        let (_tempfile, file, contender) = open_lock_pair().await;

        let waiter = acquire_with_waiter(&file, 416, true, false);
        assert_eq!(file.locks.test_state_at(423), Some((1, true, 0, false)));
        drop(waiter);

        assert_eq!(file.locks.test_state_at(423), None);
        contender.try_lock_exclusive(416, 8).await.unwrap();
    }

    #[compio_macros::test]
    async fn delivered_acquisition_stays_held() {
        let (_tempfile, file, contender) = open_lock_pair().await;

        let waiter = acquire_with_waiter(&file, 432, true, false).unwrap();
        waiter.delivered();

        assert_eq!(file.locks.test_state_at(439), Some((1, true, 0, false)));
        assert!(contender.try_lock_shared(432, 8).await.is_err());
        file.unlock(432, 8).await.unwrap();
    }

    #[compio_macros::test]
    async fn dropped_shared_acquisition_on_exclusive_record_is_released_with_it() {
        let (_tempfile, file, contender) = open_lock_pair().await;
        file.try_lock_exclusive(448, 8).await.unwrap();

        assert!(acquire_with_waiter(&file, 448, false, true).is_none());

        // An unlock here would release the exclusive lock, not the shared one.
        assert_eq!(file.locks.test_state_at(455), Some((2, true, 0, false)));
        assert!(contender.try_lock_shared(448, 8).await.is_err());
        file.unlock(448, 8).await.unwrap();
        assert_eq!(file.locks.test_state_at(455), None);
        contender.try_lock_exclusive(448, 8).await.unwrap();
    }

    #[compio_macros::test]
    async fn callback_free_native_not_locked_unlock_releases_record() {
        let tempfile = tempfile::NamedTempFile::new().unwrap();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(tempfile.path())
            .await
            .unwrap();
        file.try_lock_exclusive(208, 8).await.unwrap();

        // Release the native range out of band, so the submitted exact unlock
        // reaches a completed ERROR_NOT_LOCKED failure while its File
        // reservation stays pending. Dropping the token must release the
        // record.
        let external = CompletionlessOp::new(UnlockFile::new(file.to_shared_fd(), 208, 8));
        external.complete_native(file.as_raw_fd()).unwrap();

        let reservation = file.locks.try_reserve_release(208, 8).unwrap();
        let submitted = CompletionlessOp::new(UnlockFileOp {
            inner: UnlockFile::new(file.to_shared_fd(), 208, 8),
            reservation: Some(reservation),
            handle: file.as_raw_fd(),
        });
        let error = submitted
            .complete_native(file.as_raw_fd())
            .expect_err("unlocking an already-released range must fail");
        assert_eq!(error.raw_os_error(), Some(ERROR_NOT_LOCKED as _));

        assert_eq!(file.locks.test_state_at(215), None);
    }

    #[compio_macros::test]
    async fn discarded_pending_cancelled_unlock_keeps_map_and_native_lock() {
        use windows_sys::Win32::Foundation::{ERROR_LOCK_VIOLATION, ERROR_OPERATION_ABORTED};

        let tempfile = tempfile::NamedTempFile::new().unwrap();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(tempfile.path())
            .await
            .unwrap();
        let contender = OpenOptions::new()
            .read(true)
            .write(true)
            .open(tempfile.path())
            .await
            .unwrap();
        file.try_lock_exclusive(80, 4).await.unwrap();

        let reservation = file.locks.try_reserve_release(80, 4).unwrap();
        let queued = Rc::new(Cell::new(false));
        let cancel_requested = Rc::new(Cell::new(false));
        let completed = Rc::new(Cell::new(false));
        let completion_error = Rc::new(Cell::new(None));
        let op = ControlledCancelledUnlock {
            inner: UnlockFileOp {
                inner: UnlockFile::new(file.to_shared_fd(), 80, 4),
                reservation: Some(reservation),
                handle: file.as_raw_fd(),
            },
            completion_port: Runtime::with_current(|runtime| runtime.as_raw_fd()),
            queued: queued.clone(),
            cancel_requested: cancel_requested.clone(),
            completed: completed.clone(),
            completion_error: completion_error.clone(),
        };
        let mut submit = Box::pin(Runtime::with_current(|runtime| runtime.submit(op)));
        let mut context = Context::from_waker(futures_util::task::noop_waker_ref());

        assert!(submit.as_mut().poll(&mut context).is_pending());
        assert!(queued.get(), "controlled cancelled result must be queued");
        assert!(!completed.get(), "map state must wait for the result");
        assert_eq!(file.locks.test_state_at(83), Some((1, true, 0, true)));
        drop(submit);
        assert!(
            cancel_requested.get(),
            "dropping submit must request cancel"
        );

        let deadline = Instant::now() + Duration::from_secs(5);
        while !completed.get() {
            let now = Instant::now();
            assert!(now < deadline, "cancelled completion was not observed");
            let timeout = (deadline - now).min(Duration::from_millis(100));
            Runtime::with_current(|runtime| runtime.poll_with(Some(timeout)));
        }

        assert_eq!(completion_error.get(), Some(ERROR_OPERATION_ABORTED as _));
        assert_eq!(file.locks.test_state_at(83), Some((1, true, 0, false)));
        let error = contender.try_lock_exclusive(80, 4).await.unwrap_err();
        assert_eq!(error.raw_os_error(), Some(ERROR_LOCK_VIOLATION as _));

        // The test control never called UnlockFileEx, so the real lock remains
        // held; a real unlock proves the retained map can still release it.
        file.unlock(80, 4).await.unwrap();
        assert_eq!(file.locks.test_state_at(83), None);
        contender.try_lock_exclusive(80, 4).await.unwrap();
    }

    struct ControlledCancelledUnlock {
        inner: UnlockFileOp,
        completion_port: RawFd,
        queued: Rc<Cell<bool>>,
        cancel_requested: Rc<Cell<bool>>,
        completed: Rc<Cell<bool>>,
        completion_error: Rc<Cell<Option<i32>>>,
    }

    // SAFETY: this test operation posts one controlled cancelled result for
    // its runtime-owned OVERLAPPED and forwards reconciliation to the wrapped
    // unlock operation. It does not issue a native unlock.
    unsafe impl OpCode for ControlledCancelledUnlock {
        type Control = LockOpControl;

        unsafe fn init(&mut self, control: &mut Self::Control) {
            unsafe { self.inner.init(control) };
        }

        // This control posts its own completion packet, so the driver must
        // treat it as overlapped. The real unlock operation is blocking.
        fn op_type(&self, _control: &Self::Control) -> OpType {
            OpType::Overlapped
        }

        unsafe fn operate(
            &mut self,
            _control: &mut Self::Control,
            overlapped: *mut OVERLAPPED,
        ) -> Poll<io::Result<usize>> {
            // STATUS_CANCELLED is the completion status delivered for this
            // controlled request; the test's native lock remains untouched.
            const STATUS_CANCELLED: usize = 0xC000_0120;
            // SAFETY: the runtime pins the operation and supplies its live
            // OVERLAPPED storage until it consumes the posted completion.
            unsafe {
                (*overlapped).Internal = STATUS_CANCELLED;
                (*overlapped).InternalHigh = 0;
            }
            // SAFETY: this port belongs to the runtime supplying the live
            // OVERLAPPED pointer and remains open through completion.
            let posted =
                unsafe { PostQueuedCompletionStatus(self.completion_port as _, 0, 0, overlapped) };
            if posted == 0 {
                Poll::Ready(Err(io::Error::last_os_error()))
            } else {
                self.queued.set(true);
                Poll::Pending
            }
        }

        fn cancel(
            &mut self,
            _control: &mut Self::Control,
            _overlapped: *mut OVERLAPPED,
        ) -> io::Result<()> {
            self.cancel_requested.set(true);
            Ok(())
        }

        unsafe fn set_result(
            &mut self,
            control: &mut Self::Control,
            result: &io::Result<usize>,
            extra: &Extra,
        ) {
            // SAFETY: the runtime delivers this controlled completion to the
            // same wrapped operation and its reservation.
            unsafe { self.inner.set_result(control, result, extra) };
            self.completion_error
                .set(result.as_ref().err().and_then(io::Error::raw_os_error));
            self.completed.set(control.reservation.is_none());
        }
    }
}
