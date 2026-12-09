use windows_sys::Win32::{
    Foundation::CloseHandle,
    Storage::FileSystem::{
        FlushFileBuffers, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY, LockFileEx,
        UnlockFileEx,
    },
    System::IO::OVERLAPPED,
};

use crate::{OpCode, OpType, sys::op::*};

unsafe impl OpCode for CloseFile {
    type Control = ();

    fn op_type(&self, _: &Self::Control) -> OpType {
        OpType::Blocking
    }

    unsafe fn operate(&mut self, _: &mut (), _optr: *mut OVERLAPPED) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(
            syscall!(BOOL, CloseHandle(self.fd.as_fd().as_raw_fd()))? as _,
        ))
    }
}

/// Try to lock a byte range of a file without waiting.
pub struct TryLockFile<S> {
    pub(crate) fd: S,
    pub(crate) offset: u64,
    pub(crate) len: u64,
    pub(crate) exclusive: bool,
}

impl<S> TryLockFile<S> {
    /// Create [`TryLockFile`].
    ///
    /// If `exclusive` is `false`, the lock is shared.
    pub fn new(fd: S, offset: u64, len: u64, exclusive: bool) -> Self {
        Self {
            fd,
            offset,
            len,
            exclusive,
        }
    }
}

unsafe impl<S: AsFd> OpCode for TryLockFile<S> {
    type Control = ();

    unsafe fn operate(&mut self, _: &mut (), optr: *mut OVERLAPPED) -> Poll<io::Result<usize>> {
        if let Some(overlapped) = unsafe { optr.as_mut() } {
            overlapped.Anonymous.Anonymous.Offset = (self.offset & 0xFFFFFFFF) as _;
            overlapped.Anonymous.Anonymous.OffsetHigh = (self.offset >> 32) as _;
        }
        let flags = LOCKFILE_FAIL_IMMEDIATELY
            | if self.exclusive {
                LOCKFILE_EXCLUSIVE_LOCK
            } else {
                0
            };
        let res = unsafe {
            LockFileEx(
                self.fd.as_fd().as_raw_fd(),
                flags,
                0,
                (self.len & 0xFFFFFFFF) as _,
                (self.len >> 32) as _,
                optr,
            )
        };
        win32_result(res, 0)
    }

    fn cancel(&mut self, _: &mut (), optr: *mut OVERLAPPED) -> io::Result<()> {
        cancel(self.fd.as_fd().as_raw_fd(), optr)
    }
}

/// Unlock a byte range of a file.
pub struct UnlockFile<S> {
    pub(crate) fd: S,
    pub(crate) offset: u64,
    pub(crate) len: u64,
}

impl<S> UnlockFile<S> {
    /// Create [`UnlockFile`].
    ///
    /// The range must be the same as the locked range.
    pub fn new(fd: S, offset: u64, len: u64) -> Self {
        Self { fd, offset, len }
    }
}

unsafe impl<S: AsFd> OpCode for UnlockFile<S> {
    type Control = crate::RawFd;

    unsafe fn init(&mut self, handle: &mut Self::Control) {
        // AsFd may access thread-local state. Resolve the handle before dispatch.
        *handle = self.fd.as_fd().as_raw_fd();
    }

    fn op_type(&self, _: &Self::Control) -> OpType {
        OpType::Blocking
    }

    unsafe fn operate(
        &mut self,
        handle: &mut Self::Control,
        optr: *mut OVERLAPPED,
    ) -> Poll<io::Result<usize>> {
        if let Some(overlapped) = unsafe { optr.as_mut() } {
            overlapped.Anonymous.Anonymous.Offset = (self.offset & 0xFFFFFFFF) as _;
            overlapped.Anonymous.Anonymous.OffsetHigh = (self.offset >> 32) as _;
        }
        let res = unsafe {
            UnlockFileEx(
                *handle,
                0,
                (self.len & 0xFFFFFFFF) as _,
                (self.len >> 32) as _,
                optr,
            )
        };
        win32_result(res, 0)
    }
}

unsafe impl<S: AsFd> OpCode for Sync<S> {
    type Control = ();

    fn op_type(&self, _: &Self::Control) -> OpType {
        OpType::Blocking
    }

    unsafe fn operate(&mut self, _: &mut (), _optr: *mut OVERLAPPED) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(
            syscall!(BOOL, FlushFileBuffers(self.fd.as_fd().as_raw_fd()))? as _,
        ))
    }
}
