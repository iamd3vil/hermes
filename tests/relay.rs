use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication::Fixed};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use tokio::time::sleep;

const WAIT: Duration = Duration::from_secs(15);
const POLL: Duration = Duration::from_millis(50);

#[test]
fn kafka_client_supports_tls_and_scram() {
    ClientConfig::new()
        .set("builtin.features", "ssl,sasl_scram")
        .create_native_config()
        .expect("Hermes requires librdkafka with TLS and SCRAM support");
}

/// Run: `HERMES_TEST_BROKER=127.0.0.1:9092 cargo test --test relay -- --ignored`
#[tokio::test]
#[ignore = "requires a disposable Kafka broker via HERMES_TEST_BROKER"]
async fn shutdown_after_oversized_first_record_replays_in_order_on_restart() {
    let broker = std::env::var("HERMES_TEST_BROKER").expect("set HERMES_TEST_BROKER");
    let broker = broker.trim().to_string();
    assert!(!broker.is_empty(), "HERMES_TEST_BROKER is empty");

    let ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let uid = format!("{}-{}", std::process::id(), ns.as_nanos());
    let src = format!("hermes-it-src-{uid}");
    let dst = format!("hermes-it-dst-{uid}");
    let dir = std::env::temp_dir().join(format!("hermes-it-{uid}"));
    fs::create_dir_all(&dir).unwrap();

    let mut cfg = ClientConfig::new();
    cfg.set("bootstrap.servers", &broker);
    let admin: AdminClient<DefaultClientContext> = cfg.create().unwrap();
    let opts = AdminOptions::new().operation_timeout(Some(WAIT));
    let topic = |n| NewTopic::new(n, 1, Fixed(1));
    let specs = [topic(&src), topic(&dst)];
    let (mut created, mut err) = (Vec::new(), None);
    for r in admin.create_topics(&specs, &opts).await.unwrap() {
        match r {
            Ok(name) => created.push(name),
            Err((t, e)) => err = Some(format!("create {t}: {e}")),
        }
    }

    let res = match err {
        Some(msg) => Err(msg),
        None => tokio::spawn(run_case(cfg, broker, dir.clone(), src, dst))
            .await
            .map_err(|e| format!("{e:?}")),
    };
    if !created.is_empty() {
        let refs: Vec<&str> = created.iter().map(String::as_str).collect();
        let _ = admin.delete_topics(&refs, &opts).await;
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(res.is_ok(), "relay failed: {}", res.unwrap_err());
}

async fn run_case(mut cfg: ClientConfig, broker: String, dir: PathBuf, src: String, dst: String) {
    let mut ccfg = cfg.clone();
    ccfg.set("group.id", &src);
    ccfg.set("enable.auto.commit", "false");
    let consumer: BaseConsumer = ccfg.create().unwrap();
    let t5 = Duration::from_secs(5);
    for t in [&src, &dst] {
        let end = Instant::now() + WAIT;
        while consumer.fetch_watermarks(t, 0, t5).is_err() {
            assert!(Instant::now() < end, "topic {t} not ready");
            sleep(POLL).await;
        }
    }

    let producer: FutureProducer = cfg.set("acks", "all").create().unwrap();
    let big = vec![b'x'; 4096];
    let recs = [(&b"k0"[..], &big[..]), (b"k1", b"s1"), (b"k2", b"s2")];
    for (i, (k, v)) in recs.into_iter().enumerate() {
        let rec = FutureRecord::to(&src).partition(0).key(k).payload(v);
        let d = producer.send(rec, WAIT).await.unwrap();
        assert_eq!((d.partition, d.offset), (0, i as i64));
    }

    let offsets = dir.join("offsets.json");
    let offset = || -> Option<i64> {
        let v: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&offsets).ok()?).unwrap();
        v.get("mappings")?.get(&src)?.get("0")?.as_i64()
    };
    let off = offsets.display().to_string();
    let base = format!(
        "[relay]\noffset_file = {off:?}\nflush_offsets_every_ms = 100\n\
         max_in_flight_per_partition = 16\nmax_in_flight_bytes = 65536\nretry_backoff_ms = 50\n\
         metadata_timeout_ms = 5000\nqueue_timeout_ms = 5000\nmetrics_enabled = false\n\
         [source]\nbootstrap_servers = {broker:?}\n[destination]\nbootstrap_servers = {broker:?}\n\
         [[topics]]\nname = {src:?}\nsource_topic = {src:?}\ndestination_topic = {dst:?}\ninitial_offset = \"earliest\"\n"
    );
    let r1 = format!("{base}[destination.properties]\n\"message.max.bytes\" = \"2048\"\n");

    run_hermes(
        &dir,
        "r1",
        &r1,
        &[("produce failed", 2), ("relayed message", 2)],
    )
    .await;
    assert!(matches!(offset(), None | Some(0)));
    let (lo, hi) = consumer.fetch_watermarks(&dst, 0, t5).unwrap();
    assert_eq!(hi - lo, 2, "later small records must reach dst on run1");

    run_hermes(&dir, "r2", &base, &[("relayed message", 3)]).await;
    assert_eq!(offset(), Some(3));
    let (lo, hi) = consumer.fetch_watermarks(&dst, 0, t5).unwrap();
    assert_eq!(
        hi - lo,
        5,
        "dst must have 2 concurrent + 3 replayed records"
    );

    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&dst, 0, Offset::Offset(lo))
        .unwrap();
    consumer.assign(&tpl).unwrap();
    let (mut keys, end) = (Vec::with_capacity(5), Instant::now() + WAIT);
    while keys.len() < 5 && Instant::now() < end {
        if let Some(Ok(m)) = consumer.poll(Duration::from_millis(100)) {
            keys.push(m.key().unwrap_or_default().to_vec());
        }
    }
    let expected: Vec<Vec<u8>> = [b"k1", b"k2", b"k0", b"k1", b"k2"]
        .into_iter()
        .map(|k| k.to_vec())
        .collect();
    assert_eq!(keys, expected);
}

struct Guard(Child);
impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn run_hermes(dir: &Path, tag: &str, cfg: &str, expects: &[(&str, usize)]) {
    let cfg_p = dir.join(format!("{tag}.toml"));
    let log_p = dir.join(format!("{tag}.log"));
    fs::write(&cfg_p, cfg).unwrap();
    let out = File::create(&log_p).unwrap();
    let err = out.try_clone().unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_hermes"));
    cmd.arg("--config").arg(&cfg_p).env("RUST_LOG", "info");
    cmd.stdout(out).stderr(err);
    let mut g = Guard(cmd.spawn().unwrap());
    let log = || fs::read_to_string(&log_p).unwrap_or_default();

    let end = Instant::now() + WAIT;
    loop {
        let text = log();
        if expects.iter().all(|(s, n)| text.matches(s).count() >= *n) {
            break;
        }
        let exit = g.0.try_wait().unwrap();
        assert!(exit.is_none(), "{tag} exited:\n{text}");
        assert!(Instant::now() < end, "{tag} wait {expects:?}:\n{text}");
        sleep(POLL).await;
    }
    let pid = g.0.id().to_string();
    let kill = Command::new("kill").args(["-INT", &pid]).status().unwrap();
    assert!(kill.success(), "kill -INT {pid} failed");
    let end = Instant::now() + WAIT;
    loop {
        if let Some(s) = g.0.try_wait().unwrap() {
            assert!(s.success(), "{tag} exit ({s}):\n{}", log());
            return;
        }
        assert!(Instant::now() < end, "{tag} SIGINT timeout:\n{}", log());
        sleep(POLL).await;
    }
}
