//! Run with PODCACHE_DAEMON pointing at a built podcached.

use podcache::{Error, Options, PodCache, Ttl};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Pod {
    cache: PodCache,
    opt: Options,
    dir: PathBuf,
}

impl Pod {
    fn new() -> Self {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("pcrs{}-{n}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let mut opt = Options::new("16mb");
        opt.socket_path = dir.join("c.sock");
        opt.op_timeout = Duration::from_secs(2);
        Pod { cache: PodCache::open(opt.clone()).unwrap(), opt, dir }
    }

    fn pid(&self) -> i64 {
        self.cache.stats().unwrap()["pid"]
    }
}

impl Drop for Pod {
    fn drop(&mut self) {
        if let Ok(stats) = self.cache.stats() {
            kill("-TERM", stats["pid"]);
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn kill(signal: &str, pid: i64) {
    assert!(Command::new("kill").args([signal, &pid.to_string()]).status().unwrap().success());
}

fn ok(v: &str) -> Result<Vec<u8>, String> {
    Ok(v.as_bytes().to_vec())
}

#[test]
fn basics() {
    let pod = Pod::new();
    let c = &pod.cache;
    assert_eq!(c.get("k"), None);
    assert!(c.set("k", b"a\r\nb\0", Ttl::After(Duration::from_secs(60))));
    assert_eq!(c.get("k").unwrap(), b"a\r\nb\0");
    assert!(matches!(c.ttl("k").unwrap(), Some(Ttl::After(d)) if d <= Duration::from_secs(60)));
    assert!(c.set("k2", b"", Ttl::Never));
    assert_eq!(c.ttl("k2").unwrap(), Some(Ttl::Never));
    let many = c.get_many(&["k2", "nope"]);
    assert_eq!((many.len(), many["k2"].len()), (1, 0));
    c.delete(&["k", "k2"]).unwrap();
    assert_eq!(c.get("k"), None);
    assert_eq!(c.ttl("k").unwrap(), None);
    assert_eq!(c.incr("n", 1, Ttl::Default).unwrap(), 1);
    assert_eq!(c.incr("n", 5, Ttl::Default).unwrap(), 6);
    assert!(c.expire("n", Duration::from_millis(20)).unwrap());
    thread::sleep(Duration::from_millis(50));
    assert_eq!(c.get("n"), None);
    assert!(!c.set("big", &vec![0; 2 << 20], Ttl::Never));
    assert!(!c.set("huge", &vec![0; 10 << 20], Ttl::Never));
    c.set("text", b"abc", Ttl::Never);
    assert!(matches!(c.incr("text", 1, Ttl::Never), Err(Error::Server(_))));
}

#[test]
fn config_mismatch_and_missing_daemon() {
    let pod = Pod::new();
    let mut opt = pod.opt.clone();
    opt.eviction = "lru".into();
    assert!(matches!(PodCache::open(opt), Err(Error::ConfigMismatch(_))));
    let mut opt = pod.opt.clone();
    opt.socket_path = pod.dir.join("d.sock");
    opt.daemon_path = "/does/not/exist".into();
    assert!(matches!(PodCache::open(opt), Err(Error::Unavailable(_))));
}

#[test]
fn stampede() {
    let pod = Pod::new();
    let loads = AtomicUsize::new(0);
    thread::scope(|s| {
        for _ in 0..50 {
            s.spawn(|| {
                let v = pod.cache.get_or_load("k", Ttl::Never, || {
                    loads.fetch_add(1, Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(200));
                    ok("value")
                });
                assert_eq!(v, ok("value"));
            });
        }
    });
    assert_eq!(loads.load(Ordering::SeqCst), 1);
}

#[test]
fn failed_load_and_panic_pass_on() {
    let pod = Pod::new();
    let c = &pod.cache;
    assert_eq!(c.get_or_load("k", Ttl::Never, || Err("boom")), Err("boom"));
    let panicked = thread::scope(|s| {
        s.spawn(|| c.get_or_load::<(), _>("k", Ttl::Never, || panic!("expected by the test"))).join()
    });
    assert!(panicked.is_err());
    let start = Instant::now();
    assert_eq!(c.get_or_load("k", Ttl::Never, || ok("7")), ok("7"));
    assert!(start.elapsed() < Duration::from_secs(1));
}

#[test]
fn delete_during_load() {
    let pod = Pod::new();
    let v = pod.cache.get_or_load("k", Ttl::Never, || {
        pod.cache.delete(&["k"]).unwrap();
        ok("old")
    });
    assert_eq!(v, ok("old"));
    assert_eq!(pod.cache.get("k"), None);
}

#[test]
fn daemon_crash() {
    let pod = Pod::new();
    let old = pod.pid();
    kill("-KILL", old);
    for _ in 0..20 {
        assert_eq!(pod.cache.get_or_load("k", Ttl::Never, || ok("loaded")), ok("loaded"));
    }
    pod.cache.delete(&["k"]).unwrap();
    let new = pod.pid();
    assert_ne!(new, old);
    kill("-KILL", new);
    pod.cache.delete(&["k"]).unwrap(); // must bring it back
}
