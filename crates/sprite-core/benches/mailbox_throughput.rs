use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use sprite_core::{Engine, Message};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn bench_mailbox(c: &mut Criterion) {
   let mut group = c.benchmark_group("mailbox_throughput");

   // ------------------------------------------------------------
   // 1 actor × 1000 messages
   // ------------------------------------------------------------
   {
       const MSG_COUNT: u64 = 1000;

       let engine = Engine::new();
       let counter = Arc::new(AtomicUsize::new(0));
       let c = counter.clone();

       let handle = engine.spawn("sink", move |ctx| {
           let c = c.clone();
           ctx.on_message(move |_| {
               c.fetch_add(1, Ordering::Relaxed);
           });
       });

       // Heuristic: let the actor thread start before measuring.
       std::thread::sleep(Duration::from_millis(50));

       group.throughput(Throughput::Elements(MSG_COUNT));
       group.bench_function("1_actor_1000_msgs", |b| {
           b.iter(|| {
               counter.store(0, Ordering::Relaxed);
               for i in 0..MSG_COUNT {
                   handle.send(Message::int(i as i64));
               }
               while counter.load(Ordering::Relaxed) < MSG_COUNT as usize {
                   std::thread::yield_now();
               }
           });
       });
   }

   // ------------------------------------------------------------
   // 100 actors × 100 messages each  (10 000 total)
   // Per-actor counters eliminate false sharing on the hot path.
   // ------------------------------------------------------------
   {
       const ACTORS: usize = 100;
       const MSGS_PER_ACTOR: u64 = 100;
       const TOTAL: u64 = ACTORS as u64 * MSGS_PER_ACTOR;

       let engine = Engine::new();

       let actors: Vec<_> = (0..ACTORS)
           .map(|id| {
               let counter = Arc::new(AtomicUsize::new(0));
               let c = counter.clone();
               let handle = engine.spawn(&format!("sink-{}", id), move |ctx| {
                   let c = c.clone();
                   ctx.on_message(move |_| {
                       c.fetch_add(1, Ordering::Relaxed);
                   });
               });
               (handle, counter)
           })
           .collect();

       std::thread::sleep(Duration::from_millis(50));

       group.throughput(Throughput::Elements(TOTAL));
       group.bench_function("100_actors_100_msgs_each", |b| {
           b.iter(|| {
               for (_, counter) in &actors {
                   counter.store(0, Ordering::Relaxed);
               }
               for (handle, _) in &actors {
                   for i in 0..MSGS_PER_ACTOR {
                       handle.send(Message::int(i as i64));
                   }
               }
               for (_, counter) in &actors {
                   while counter.load(Ordering::Relaxed) < MSGS_PER_ACTOR as usize {
                       std::thread::yield_now();
                   }
               }
           });
       });
   }

   // ------------------------------------------------------------
   // 1000 actors × 1 message each  (pure fan-out / dispatch cost)
   // Per-actor counters isolate mailbox/dispatch overhead from
   // cache-line contention.
   // ------------------------------------------------------------
   {
       const ACTORS: usize = 1000;
       const TOTAL: u64 = ACTORS as u64;

       let engine = Engine::new();

       let actors: Vec<_> = (0..ACTORS)
           .map(|id| {
               let counter = Arc::new(AtomicUsize::new(0));
               let c = counter.clone();
               let handle = engine.spawn(&format!("sink-{}", id), move |ctx| {
                   let c = c.clone();
                   ctx.on_message(move |_| {
                       c.fetch_add(1, Ordering::Relaxed);
                   });
               });
               (handle, counter)
           })
           .collect();

       std::thread::sleep(Duration::from_millis(50));

       group.throughput(Throughput::Elements(TOTAL));
       group.bench_function("1000_actors_1_msg_each", |b| {
           b.iter(|| {
               for (_, counter) in &actors {
                   counter.store(0, Ordering::Relaxed);
               }
               for (handle, _) in &actors {
                   handle.send(Message::int(1));
               }
               for (_, counter) in &actors {
                   while counter.load(Ordering::Relaxed) < 1 {
                       std::thread::yield_now();
                   }
               }
           });
       });
   }

   group.finish();
}

criterion_group!(benches, bench_mailbox);
criterion_main!(benches);

