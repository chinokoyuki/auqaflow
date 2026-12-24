use std::io::{self, BufRead, Write};

use windows_sys::Win32::Foundation::{GetLastError, HANDLE};
use windows_sys::Win32::System::Console::{
    ENABLE_ECHO_INPUT, GetConsoleMode, GetStdHandle, STD_INPUT_HANDLE, SetConsoleMode,
};

fn stdin_handle() -> HANDLE {
    unsafe { GetStdHandle(STD_INPUT_HANDLE) }
}

pub fn is_stdin_console() -> bool {
    let mut mode = 0u32;
    let handle = stdin_handle();
    !handle.is_null() && unsafe { GetConsoleMode(handle, &mut mode) } != 0
}

fn masked_console_session<R>(
    initial_mode: Option<u32>,
    mut set_mode: impl FnMut(u32) -> bool,
    read_body: impl FnOnce() -> io::Result<R>,
) -> io::Result<R> {
    let Some(original) = initial_mode else {
        return read_body();
    };

    // Fail closed: never read secret input if echo could not be disabled.
    if !set_mode(original & !ENABLE_ECHO_INPUT) {
        return Err(io::Error::from_raw_os_error(unsafe {
            GetLastError() as i32
        }));
    }

    let result = read_body();
    let restored = set_mode(original);
    if result.is_ok() && !restored {
        return Err(io::Error::from_raw_os_error(unsafe {
            GetLastError() as i32
        }));
    }
    result
}

pub fn read_masked_line(prompt: &str) -> io::Result<String> {
    let handle = stdin_handle();
    let mut original_mode = 0u32;
    let initial_mode =
        if !handle.is_null() && unsafe { GetConsoleMode(handle, &mut original_mode) } != 0 {
            Some(original_mode)
        } else {
            None
        };

    let is_console = initial_mode.is_some();
    if is_console {
        eprint!("{prompt}");
        io::stderr().flush()?;
    }

    let outcome = masked_console_session(
        initial_mode,
        |mode| unsafe { SetConsoleMode(handle, mode) != 0 },
        || {
            let mut line = String::new();
            let n = io::stdin().lock().read_line(&mut line)?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "credential input reached end of input",
                ));
            }
            Ok(line)
        },
    );

    if is_console {
        eprintln!();
    }
    let mut line = outcome?;
    while line.ends_with('\n') || line.ends_with('\r') {
        line.pop();
    }
    Ok(line)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    #[test]
    fn masked_session_aborts_without_reading_when_echo_disable_fails() {
        let read_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = Arc::clone(&read_called);
        let result = masked_console_session(
            Some(0x0001 | ENABLE_ECHO_INPUT),
            |_mode| false,
            move || {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok("should never be read".to_owned())
            },
        );
        assert!(result.is_err());
        assert!(!read_called.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn masked_session_restores_original_mode_on_success_and_read_error() {
        let original = 0x0001 | ENABLE_ECHO_INPUT;
        for body_fails in [false, true] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let log = Arc::clone(&calls);
            let res = masked_console_session(
                Some(original),
                move |mode| {
                    log.lock().unwrap().push(mode);
                    true
                },
                || {
                    if body_fails {
                        Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "simulated read error",
                        ))
                    } else {
                        Ok("secret".to_owned())
                    }
                },
            );
            if body_fails {
                assert!(res.is_err());
            } else {
                assert_eq!(res.unwrap(), "secret");
            }
            let seen = calls.lock().unwrap().clone();
            assert_eq!(seen, vec![original & !ENABLE_ECHO_INPUT, original]);
        }
    }
}
