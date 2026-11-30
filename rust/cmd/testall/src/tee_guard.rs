use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::os::fd::{FromRawFd, RawFd};
use std::path::{Path, PathBuf};
use std::thread::{self, JoinHandle};

// ---------------------------------------------------------------------------
// Internal: one pipe + reader thread per stream (stdout or stderr).
// ---------------------------------------------------------------------------
struct StreamPipe {
    reader_thread: Option<JoinHandle<io::Result<()>>>,
    saved_fd: RawFd,
    target_fd: RawFd,
}

impl StreamPipe {
    fn start(
        target_fd: RawFd,
        log_file: File,
        tee_terminal: bool,
        buffer_cap: usize,
    ) -> io::Result<Self> {
        let mut pipe_fds = [0 as RawFd; 2];
        // SAFETY: `pipe_fds` points to two valid RawFd slots.
        if unsafe { libc::pipe(pipe_fds.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let read_fd = pipe_fds[0];
        let write_fd = pipe_fds[1];

        // Flush the matching Rust handle before we swap the FD out from under it.
        if target_fd == libc::STDOUT_FILENO {
            let _ = io::stdout().flush();
        } else if target_fd == libc::STDERR_FILENO {
            let _ = io::stderr().flush();
        }

        // SAFETY: `target_fd` is STDOUT_FILENO or STDERR_FILENO.
        let saved_fd = unsafe { libc::dup(target_fd) };
        if saved_fd < 0 {
            let err = io::Error::last_os_error();
            unsafe {
                libc::close(read_fd);
                libc::close(write_fd);
            }
            return Err(err);
        }

        // The reader thread needs its own descriptor for mirroring. Keep
        // `saved_fd` in this struct so finish() can always restore the target.
        let terminal_fd = if tee_terminal {
            let fd = unsafe { libc::dup(saved_fd) };
            if fd < 0 {
                let err = io::Error::last_os_error();
                unsafe {
                    libc::close(read_fd);
                    libc::close(write_fd);
                    libc::close(saved_fd);
                }
                return Err(err);
            }
            Some(fd)
        } else {
            None
        };

        // SAFETY: Redirects `target_fd` atomically to the pipe write end.
        if unsafe { libc::dup2(write_fd, target_fd) } < 0 {
            let err = io::Error::last_os_error();
            unsafe {
                libc::close(read_fd);
                libc::close(write_fd);
                libc::close(saved_fd);
                if let Some(fd) = terminal_fd {
                    libc::close(fd);
                }
            }
            return Err(err);
        }

        // SAFETY: `target_fd` now holds the write end; drop the extra copy.
        unsafe { libc::close(write_fd) };

        // Wrap descriptors before spawning so a thread creation failure drops
        // them instead of leaking the raw file descriptors.
        let mut pipe_reader = unsafe { File::from_raw_fd(read_fd) };
        let mut term_file = terminal_fd.map(|fd| unsafe { File::from_raw_fd(fd) });
        let reader_thread = match thread::Builder::new().spawn(move || -> io::Result<()> {
            let mut buf_writer = BufWriter::with_capacity(buffer_cap, log_file);
            let mut chunk = [0u8; 8192];

            loop {
                let n = pipe_reader.read(&mut chunk)?;
                if n == 0 {
                    break;
                }
                buf_writer.write_all(&chunk[..n])?;
                if let Some(ref mut term) = term_file {
                    term.write_all(&chunk[..n])?;
                }
            }

            buf_writer.flush()?;
            if let Some(ref mut term) = term_file {
                term.flush()?;
            }
            Ok(())
        }) {
            Ok(handle) => handle,
            Err(err) => {
                unsafe {
                    libc::close(target_fd);
                    libc::dup2(saved_fd, target_fd);
                    libc::close(saved_fd);
                }
                return Err(err);
            }
        };

        Ok(Self {
            reader_thread: Some(reader_thread),
            saved_fd,
            target_fd,
        })
    }

    fn finish(mut self) -> io::Result<()> {
        // Flush Rust-side buffers, then close the FD to send EOF to the reader.
        if self.target_fd == libc::STDOUT_FILENO {
            let _ = io::stdout().flush();
        } else if self.target_fd == libc::STDERR_FILENO {
            let _ = io::stderr().flush();
        }

        // SAFETY: Closing sends EOF to the pipe reader thread.
        unsafe { libc::close(self.target_fd) };

        let reader_result = if let Some(handle) = self.reader_thread.take() {
            match handle.join() {
                Ok(res) => res,
                Err(_) => Err(io::Error::other("stream reader thread panicked")),
            }
        } else {
            Ok(())
        };

        // Restore original descriptor from the duplicate retained by this struct.
        let restore_result = if self.saved_fd >= 0 {
            let result = if unsafe { libc::dup2(self.saved_fd, self.target_fd) } < 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(())
            };
            unsafe { libc::close(self.saved_fd) };
            result
        } else {
            Ok(())
        };
        reader_result.and(restore_result)
    }
}

// ---------------------------------------------------------------------------
// Public guard — same shape as the old StdoutTeeGuard.
// ---------------------------------------------------------------------------
pub struct StdoutTeeGuard {
    out_pipe: Option<StreamPipe>,
    err_pipe: Option<StreamPipe>,
    finished: bool,
}

impl StdoutTeeGuard {
    /// Backwards-compatible entry point.
    ///
    /// `file_name` is still honored for stdout (e.g. "run.log"); stderr always
    /// goes to `stderr.log` alongside it. Pass `tee_terminal = true` to keep
    /// live output on the terminal while still logging.
    pub fn start(log_dir: &Path, file_name: &str, tee_terminal: bool) -> io::Result<Self> {
        fs::create_dir_all(log_dir)?;

        let out_path: PathBuf = log_dir.join(file_name);
        let err_path: PathBuf = log_dir.join("stderr.log");

        let out_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&out_path)?;
        let err_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&err_path)?;

        let out_pipe = StreamPipe::start(libc::STDOUT_FILENO, out_file, tee_terminal, 64 * 1024)?;
        let err_pipe =
            match StreamPipe::start(libc::STDERR_FILENO, err_file, tee_terminal, 16 * 1024) {
                Ok(pipe) => pipe,
                Err(err) => {
                    let _ = out_pipe.finish();
                    return Err(err);
                }
            };

        Ok(Self {
            out_pipe: Some(out_pipe),
            err_pipe: Some(err_pipe),
            finished: false,
        })
    }

    /// Same signature as before. Idempotent; safe to call from a SIGINT path.
    pub fn finish(mut self) -> io::Result<()> {
        self.finish_inner()
    }

    fn finish_inner(&mut self) -> io::Result<()> {
        if self.finished {
            return Ok(());
        }
        self.finished = true;

        // Finish stdout first, then stderr, so anything the stdout teardown
        // prints (e.g. panics on the err side) still lands in stderr.log.
        let out_res = if let Some(p) = self.out_pipe.take() {
            p.finish()
        } else {
            Ok(())
        };
        let err_res = if let Some(p) = self.err_pipe.take() {
            p.finish()
        } else {
            Ok(())
        };
        out_res.and(err_res)
    }
}

impl Drop for StdoutTeeGuard {
    fn drop(&mut self) {
        // Safety net for early return / `?` / panic paths. Without this, a
        // forgotten `finish()` would leave FD 1 and FD 2 pointed at pipes whose
        // readers have exited.
        let _ = self.finish_inner();
    }
}
