use criterion::{criterion_group, criterion_main, Criterion};
use sprite_core::{Engine, Message};
use std::time::Duration;

fn bench_recovery(c: &mut Criterion) {
    let engine = Engine::new();
    let handle = engine.spawn("bench", |ctx| {
        let _ = ctx.use_state("x", 1i64);
        ctx.on_message(|_| panic!("boom"));
    });
    std::thread::sleep(Duration::from_millis(20));

    c.bench_function("actor_recovery", |b| {
        b.iter(|| {
            handle.send(Message::text("go"));
            std::thread::sleep(Duration::from_millis(1));
        });
    });
}

criterion_group!(benches, bench_recovery);
criterion_main!(benches);
