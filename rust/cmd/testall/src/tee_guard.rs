use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::os::fd::{FromRawFd, RawFd};
use std::path::PathBuf;
use std::thread::{self, JoinHandle};

pub struct StdoutTeeGuard {
    reader_thread: Option<JoinHandle<io::Result<()>>>,
    saved_stdout_fd: RawFd,
}

impl StdoutTeeGuard {
    pub fn start(log_dir: &std::path::Path, file_name: &str, tee_terminal: bool) -> io::Result<Self> {
        fs::create_dir_all(log_dir)?;
        let log_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(log_dir.join(file_name))?;

        let mut pipe_fds = [0 as RawFd; 2];
        // SAFETY: `pipe_fds` points to two valid `RawFd` slots.
        if unsafe { libc::pipe(pipe_fds.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let read_fd = pipe_fds[0];
        let write_fd = pipe_fds[1];

        // Flush existing Rust stdout before redirecting FD 1.
        let _ = io::stdout().flush();

        // Duplicate current stdout (FD 1) so we can still print to terminal if desired.
        // SAFETY: `STDOUT_FILENO` (1) is a standard descriptor.
        let saved_stdout_fd = unsafe { libc::dup(libc::STDOUT_FILENO) };
        if saved_stdout_fd < 0 {
            unsafe {
                libc::close(read_fd);
                libc::close(write_fd);
            }
            return Err(io::Error::last_os_error());
        }

        // Point FD 1 at the pipe's write end.
        // SAFETY: Replaces FD 1 atomically with `write_fd`.
        if unsafe { libc::dup2(write_fd, libc::STDOUT_FILENO) } < 0 {
            unsafe {
                libc::close(read_fd);
                libc::close(write_fd);
                libc::close(saved_stdout_fd);
            }
            return Err(io::Error::last_os_error());
        }

        // Close extra `write_fd` copy; FD 1 now holds the write end.
        unsafe { libc::close(write_fd) };

        let reader_thread = thread::spawn(move || -> io::Result<()> {
            // SAFETY: `read_fd` is owned exclusively by this reader thread.
            let mut pipe_reader = unsafe { File::from_raw_fd(read_fd) };
            let mut term_out = if tee_terminal {
                // SAFETY: `saved_stdout_fd` is owned by this reader thread after `dup`.
                Some(unsafe { File::from_raw_fd(saved_stdout_fd) })
            } else {
                unsafe { libc::close(saved_stdout_fd) };
                None
            };

            let mut buf_writer = BufWriter::with_capacity(64 * 1024, log_file);
            let mut chunk = [0u8; 8192];

            loop {
                let n = pipe_reader.read(&mut chunk)?;
                if n == 0 {
                    break;
                }
                buf_writer.write_all(&chunk[..n])?;
                if let Some(ref mut term) = term_out {
                    term.write_all(&chunk[..n])?;
                }
            }

            buf_writer.flush()?;
            if let Some(ref mut term) = term_out {
                term.flush()?;
            }
            Ok(())
        });

        Ok(Self {
            reader_thread: Some(reader_thread),
            saved_stdout_fd,
        })
    }

    pub fn finish(mut self) -> io::Result<()> {
        // Flush Rust's stdout buffer and close FD 1 to send EOF to the pipe reader.
        let _ = io::stdout().flush();
        // SAFETY: Closing FD 1 unblocks `pipe_reader.read` with EOF (0 bytes).
        unsafe { libc::close(libc::STDOUT_FILENO) };

        if let Some(handle) = self.reader_thread.take() {
            match handle.join() {
                Ok(res) => res?,
                Err(_) => return Err(io::Error::other("stdout log reader thread panicked")),
            }
        }

        // Restore FD 1 to point back to the saved terminal/original stdout.
        if self.saved_stdout_fd >= 0 {
            // SAFETY: Restores FD 1 before process exit.
            let _ = unsafe { libc::dup2(self.saved_stdout_fd, libc::STDOUT_FILENO) };
        }
        Ok(())
    }
}