use criterion::{criterion_group, criterion_main, Criterion};
use sprite_core::{Engine, Message};
use std::time::Duration;

fn bench_mailbox(c: &mut Criterion) {
    c.bench_function("mailbox_throughput_1000", |b| {
        b.iter(|| {
            let engine = Engine::new();
            let handle = engine.spawn("sink", |ctx| {
                ctx.on_message(|_| {});
            });
            std::thread::sleep(Duration::from_millis(5));
            for i in 0..1000 {
                handle.send(Message::int(i));
            }
            std::thread::sleep(Duration::from_millis(10));
        });
    });
}

criterion_group!(benches, bench_mailbox);
criterion_main!(benches);
