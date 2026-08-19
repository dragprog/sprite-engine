use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use sprite_core::{Engine, Message};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn bench_mailbox(c: &mut Criterion) {
    let mut group = c.benchmark_group("mailbox_throughput");

    // ------------------------------------------------------------
    // 1 actor, 1000 messages
    // ------------------------------------------------------------
    {
        let msg_count: u64 = 1000;

        let engine = Engine::new();
        let processed = Arc::new(AtomicUsize::new(0));
        let p = processed.clone();

        let handle = engine.spawn("sink", move |ctx| {
            let p = p.clone();
            ctx.on_message(move |_| {
                p.fetch_add(1, Ordering::Relaxed);
            });
        });

        std::thread::sleep(Duration::from_millis(50));

        group.throughput(Throughput::Elements(msg_count));
        group.bench_function("1_actor_1000_msgs", |b| {
            b.iter(|| {
                processed.store(0, Ordering::Relaxed);
                for i in 0..msg_count {
                    handle.send(Message::int(i as i64));
                }
                while processed.load(Ordering::Relaxed) < msg_count as usize {
                    std::hint::spin_loop();
                }
            });
        });
    }

    // ------------------------------------------------------------
    // 100 actors, 100 messages each  (10 000 total)
    // ------------------------------------------------------------
    {
        let actors: usize = 100;
        let msgs_per_actor: u64 = 100;
        let total: u64 = actors as u64 * msgs_per_actor;

        let engine = Engine::new();
        let processed = Arc::new(AtomicUsize::new(0));

        let handles: Vec<_> = (0..actors)
            .map(|id| {
                let p = processed.clone();
                engine.spawn(&format!("sink-{}", id), move |ctx| {
                    let p = p.clone();
                    ctx.on_message(move |_| {
                        p.fetch_add(1, Ordering::Relaxed);
                    });
                })
            })
            .collect();

        std::thread::sleep(Duration::from_millis(50));

        group.throughput(Throughput::Elements(total));
        group.bench_function("100_actors_100_msgs_each", |b| {
            b.iter(|| {
                processed.store(0, Ordering::Relaxed);
                for h in &handles {
                    for i in 0..msgs_per_actor {
                        h.send(Message::int(i as i64));
                    }
                }
                while processed.load(Ordering::Relaxed) < total as usize {
                    std::hint::spin_loop();
                }
            });
        });
    }

    // ------------------------------------------------------------
    // 1000 actors, 1 message each  (pure fan-out overhead)
    // ------------------------------------------------------------
    {
        let actors: usize = 1000;
        let total: u64 = actors as u64;

        let engine = Engine::new();
        let processed = Arc::new(AtomicUsize::new(0));

        let handles: Vec<_> = (0..actors)
            .map(|id| {
                let p = processed.clone();
                engine.spawn(&format!("sink-{}", id), move |ctx| {
                    let p = p.clone();
                    ctx.on_message(move |_| {
                        p.fetch_add(1, Ordering::Relaxed);
                    });
                })
            })
            .collect();

        std::thread::sleep(Duration::from_millis(50));

        group.throughput(Throughput::Elements(total));
        group.bench_function("1000_actors_1_msg_each", |b| {
            b.iter(|| {
                processed.store(0, Ordering::Relaxed);
                for h in &handles {
                    h.send(Message::int(1));
                }
                while processed.load(Ordering::Relaxed) < total as usize {
                    std::hint::spin_loop();
                }
            });
        });
    }

    group.finish();
}

criterion_group!(benches, bench_mailbox);
criterion_main!(benches);

