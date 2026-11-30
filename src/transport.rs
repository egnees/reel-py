use crate::json::{parse, quote, Json};
use crate::{Error, ErrorKind, PythonOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

pub(crate) const MAX_FRAME: usize = 8 * 1024 * 1024;

// Keep the command line short on Windows. os.read consumes exactly one startup
// frame without buffering any bytes belonging to the following init request.
const BOOTSTRAP: &str = r#"import os,sys,json,struct
if os.name == 'nt':
    import msvcrt
    msvcrt.setmode(0, os.O_BINARY)
    msvcrt.setmode(1, os.O_BINARY)
def read_exact(length):
    data = bytearray()
    while len(data) < length:
        chunk = os.read(0, length - len(data))
        if not chunk:
            raise EOFError('truncated startup frame')
        data.extend(chunk)
    return data
length = struct.unpack('>I', read_exact(4))[0]
if length > 8 * 1024 * 1024:
    raise ValueError('startup frame exceeds 8 MiB')
sources = json.loads(read_exact(length))
sys.argv = [sys.argv[0], sources['api']]
exec(compile(sources['worker'], '<reel-py-worker>', 'exec'))
"#;

pub(crate) struct Worker {
    child: Child,
    commands: mpsc::Sender<String>,
    replies: mpsc::Receiver<Result<String, Error>>,
    stopped: bool,
    rpc_count: u64,
    request_bytes: u64,
    response_bytes: u64,
}

impl Worker {
    pub(crate) fn new(options: &PythonOptions) -> Result<Self, Error> {
        Self::with_sources(options, include_str!("worker.py"), include_str!("api.py"))
    }

    fn with_sources(options: &PythonOptions, worker: &str, api: &str) -> Result<Self, Error> {
        let startup = format!("{{\"worker\":{},\"api\":{}}}", quote(worker), quote(api));
        if startup.len() > MAX_FRAME {
            return Err(Error::new(
                ErrorKind::Resource,
                "Python startup frame exceeds 8 MiB",
            ));
        }
        let mut child = Command::new(&options.python)
            .arg("-u")
            .arg("-c")
            .arg(BOOTSTRAP)
            .env("PYTHONHASHSEED", (options.seed as u32).to_string())
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut stdin = BufWriter::new(child.stdin.take().unwrap());
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let (commands, incoming) = mpsc::channel::<String>();
        let (outgoing, replies) = mpsc::channel();
        // Both halves run off-thread, so even a full pipe has a deadline.
        let spawned = std::thread::Builder::new()
            .name("reel-py-io".into())
            .spawn(move || {
                let mut startup = Some(startup);
                while let Ok(request) = incoming.recv() {
                    let result = (|| -> Result<String, Error> {
                        // Startup uses the same I/O thread and absolute request
                        // deadline as init, including writes to a full pipe.
                        if let Some(startup) = startup.take() {
                            stdin.write_all(&(startup.len() as u32).to_be_bytes())?;
                            stdin.write_all(startup.as_bytes())?;
                        }
                        stdin.write_all(&(request.len() as u32).to_be_bytes())?;
                        stdin.write_all(request.as_bytes())?;
                        stdin.flush()?;
                        let mut length = [0; 4];
                        stdout.read_exact(&mut length)?;
                        let length = u32::from_be_bytes(length) as usize;
                        if length > MAX_FRAME {
                            return Err(Error::new(
                                ErrorKind::Resource,
                                "Python response frame exceeds 8 MiB",
                            ));
                        }
                        let mut data = vec![0; length];
                        stdout.read_exact(&mut data)?;
                        String::from_utf8(data).map_err(|_| {
                            Error::new(ErrorKind::Transport, "non-UTF-8 Python response")
                        })
                    })();
                    let failed = result.is_err();
                    if outgoing.send(result).is_err() || failed {
                        break;
                    }
                }
            });
        if let Err(error) = spawned {
            let _ = child.kill();
            let _ = child.wait();
            return Err(error.into());
        }
        Ok(Self {
            child,
            commands,
            replies,
            stopped: false,
            rpc_count: 0,
            request_bytes: 0,
            response_bytes: 0,
        })
    }

    pub(crate) fn request(&mut self, request: String, deadline: Instant) -> Result<Json, Error> {
        if request.len() > MAX_FRAME {
            return Err(Error::new(
                ErrorKind::Resource,
                "Python request frame exceeds 8 MiB",
            ));
        }
        if self.stopped {
            return Err(Error::new(
                ErrorKind::Transport,
                "Python worker has stopped",
            ));
        }
        remaining(deadline)?;
        self.rpc_count += 1;
        self.request_bytes += request.len() as u64;
        if self.commands.send(request).is_err() {
            self.stop();
            return Err(Error::new(ErrorKind::Transport, "Python transport closed"));
        }
        let response = match self
            .replies
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => {
                self.stop();
                return Err(error);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                self.stop();
                return Err(Error::new(
                    ErrorKind::Resource,
                    "Python operation timed out",
                ));
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                self.stop();
                return Err(Error::new(
                    ErrorKind::Transport,
                    "Python worker disconnected",
                ));
            }
        };
        self.response_bytes += response.len() as u64;
        let (response, error) = match decode_response(&response) {
            Ok(response) => response,
            Err(error) => {
                // A malformed reply may already have created a successor with
                // no Rust owner. Termination reclaims all unpublished states.
                self.stop();
                return Err(Error::with_source(
                    ErrorKind::Transport,
                    std::sync::Arc::new(error),
                ));
            }
        };
        if let Err(error) = remaining(deadline) {
            // The response can own an unpublished successor. Killing the
            // worker also reclaims it when the operation cannot return it.
            self.stop();
            return Err(error);
        }
        error.map_or(Ok(response), Err)
    }

    pub(crate) fn statistics(&self) -> (u64, u64, u64) {
        (self.rpc_count, self.request_bytes, self.response_bytes)
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped
    }

    fn stop(&mut self) {
        if !self.stopped {
            let _ = self.child.kill();
            let _ = self.child.wait();
            self.stopped = true;
        }
    }
}

fn decode_response(response: &str) -> Result<(Json, Option<Error>), Error> {
    let response = parse(response)?;
    let error = match response.field("ok")? {
        Json::Bool(true) => None,
        Json::Bool(false) => {
            let kind = match response.field("kind")?.string()? {
                "callback" => ErrorKind::Callback,
                "resource" => ErrorKind::Resource,
                "execution" => ErrorKind::Execution,
                _ => {
                    return Err(Error::new(
                        ErrorKind::Transport,
                        "invalid Python error kind",
                    ))
                }
            };
            let mut error = Error::new(kind, response.field("error")?.string()?);
            error.time_read = crate::boolean(response.field("time_read")?)?;
            Some(error)
        }
        _ => {
            return Err(Error::new(
                ErrorKind::Transport,
                "invalid Python response status",
            ))
        }
    };
    Ok((response, error))
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stop();
    }
}

/// One absolute budget covers waiting for the interpreter and all of its RPCs.
pub(crate) fn remaining(deadline: Instant) -> Result<Duration, Error> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or_else(|| Error::new(ErrorKind::Resource, "Python operation timed out"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_transfers_sources_without_command_line_limits_or_text_translation() {
        assert!(BOOTSTRAP.encode_utf16().count() < 1024);
        // Cross the Windows command limit and pipe capacity. Include bytes
        // affected by CRT text mode, plus NUL and non-ASCII Unicode scalars.
        let mut api = "\r\n\u{001a}\0🚀".repeat(16000);
        let source = r#"import json,os,struct,sys
payload = json.dumps({'ok':True,'api':sys.argv[1]}).encode('utf-8')
payload += b' ' * ((0x0a - len(payload)) % 256)
frame = memoryview(struct.pack('>I',len(payload)) + payload)
while frame:
    frame = frame[os.write(1, frame):]
"#;
        let length = format!("{{\"worker\":{},\"api\":{}}}", quote(source), quote(&api)).len();
        api.push_str(&"x".repeat((0x1a + 256 - length % 256) % 256));
        // The input header contains SUB (text-mode EOF); the reply header
        // contains LF (text-mode CRLF expansion). Both require binary mode.
        let mut worker = Worker::with_sources(&PythonOptions::default(), source, &api).unwrap();
        let response = worker
            .request("{}".into(), Instant::now() + Duration::from_secs(5))
            .unwrap();
        assert_eq!(response.field("api").unwrap().string().unwrap(), api);
    }

    #[test]
    fn invalid_responses_stop_the_worker_instead_of_leaking_unpublished_states() {
        for response in [
            "{",
            "{}",
            r#"{"ok":"yes"}"#,
            r#"{"ok":false,"kind":"execution"}"#,
            r#"{"ok":false,"kind":"unknown","error":"failure"}"#,
            r#"{"ok":false,"kind":"execution","error":false}"#,
        ] {
            let mut worker = Worker::new(&PythonOptions::default()).unwrap();
            let (send, replies) = mpsc::channel();
            worker.replies = replies;
            send.send(Ok(response.to_owned())).unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            let error = worker
                .request(r#"{"op":"stats"}"#.into(), deadline)
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Transport, "{response}");
            assert!(worker.stopped);
            assert!(worker.child.try_wait().unwrap().is_some());
            let error = worker
                .request(r#"{"op":"stats"}"#.into(), deadline)
                .unwrap_err();
            assert!(error.to_string().contains("stopped"));
            assert_eq!(worker.rpc_count, 1);
        }
    }
}
