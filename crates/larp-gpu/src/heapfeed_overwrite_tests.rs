//! Differential tests for one destination buffer per submitted heap-feed batch.
use super::remove_overwritten;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Write {
    destination: u64,
    source: u64,
    len: u64,
    tag: u32,
}

impl Write {
    fn range(&self) -> (u64, u64, u64) {
        (self.destination, self.source, self.len)
    }

    // Each write owns its original staging snapshot. Both its identity and the
    // offset into that snapshot influence the bytes subsequently read.
    fn byte(&self, offset: u64) -> u8 {
        let position = self.source + offset;
        let mut value = position.wrapping_mul(0x9e37_79b9) ^ u64::from(self.tag).wrapping_mul(0x85eb_ca6b);
        value ^= value >> 16;
        value = value.wrapping_mul(0xc2b2_ae35);
        (value ^ (value >> 29)) as u8
    }
}

fn writes(ranges: &[(u64, u64)]) -> Vec<Write> {
    ranges.iter().enumerate().map(|(i, &(destination, len))| Write {
        destination,
        source: (i * 37 % 101) as u64,
        len,
        tag: i as u32 + 1,
    }).collect()
}

fn execute(heap: &mut [u8], batch: &[Write]) {
    for write in batch {
        for offset in 0..write.len {
            heap[(write.destination + offset) as usize] = write.byte(offset);
        }
    }
}

fn check_batch(input: &[Write], initial: &[u8]) -> Vec<Write> {
    // Independent, byte-addressed last-writer oracle, deliberately different
    // from interval coverage. It detects even accidental collisions in payload bytes.
    let mut owners = vec![None; initial.len()];
    for (i, w) in input.iter().enumerate() {
        owners[w.destination as usize..(w.destination + w.len) as usize].fill(Some(i));
    }
    let mut survives: Vec<_> = input.iter().map(|w| w.len == 0).collect();
    for i in owners.into_iter().flatten() {
        survives[i] = true;
    }
    let expected: Vec<_> = input.iter().zip(&survives).filter_map(|(w, &keep)| keep.then_some(*w)).collect();
    let mut optimized = input.to_vec();
    let counts = remove_overwritten(&mut optimized, Write::range);
    assert!(!counts.invalid_bounds);
    assert_eq!(counts.input_writes, input.len() as u64);
    assert_eq!(counts.input_bytes, input.iter().map(|w| w.len).sum::<u64>());
    assert_eq!(counts.skipped_writes, (input.len() - expected.len()) as u64);
    assert_eq!(counts.skipped_bytes, input.iter().zip(survives).filter_map(|(w, keep)| (!keep).then_some(w.len)).sum::<u64>());
    assert_eq!(optimized, expected, "survivor identity, order, source offset or length changed");
    let mut stock = initial.to_vec();
    let mut result = initial.to_vec();
    execute(&mut stock, input);
    execute(&mut result, &optimized);
    assert_eq!(stock, result, "bytes changed after filtering {input:?}");
    optimized
}

#[test]
fn union_coverage_handles_partial_overlaps_holes_and_zero_length() {
    let initial = [0x6d; 64];
    let cases: &[(&[(u64,u64)], &[u32])] = &[
        (&[], &[]),
        (&[(0,0), (64,0)], &[1,2]),
        (&[(4,16), (4,16)], &[2]),
        // No single rewrite covers the original. The later sources together do.
        (&[(4,16), (12,8), (4,8)], &[2,3]),
        // A single untouched byte requires the whole first write to survive.
        (&[(4,16), (13,7), (4,8)], &[1,2,3]),
        // Endpoint contact is disjoint; extensive partial overlap does not suffice.
        (&[(0,12), (12,6), (18,2), (1,9)], &[1,2,3,4]),
        (&[(10,12), (13,3), (10,4), (18,4), (14,4)], &[3,4,5]),
        (&[(0,32), (31,1), (1,30), (0,1), (9,0)], &[2,3,4,5]),
        // Survivors are deliberately in descending address order.
        (&[(48,8), (24,8), (12,8), (48,8)], &[2,3,4]),
    ];
    for &(ranges, wanted) in cases {
        let kept = check_batch(&writes(ranges), &initial);
        assert_eq!(kept.iter().map(|w| w.tag).collect::<Vec<_>>(), wanted);
    }
}

#[test]
fn exhaustive_small_ranges_match_last_writer_bytes() {
    // All 15 legal half-open ranges of a four-byte heap, every ordered triple.
    let ranges: Vec<_> = (0..=4).flat_map(|a| (a..=4).map(move |b| (a,b-a))).collect();
    for &a in &ranges {
        for &b in &ranges {
            for &c in &ranges {
                check_batch(&writes(&[a,b,c]), &[0x07,0xb3,0x84,0xd9]);
            }
        }
    }
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

#[test]
fn randomized_snapshots_preserve_untouched_and_overlapping_bytes() {
    let mut state = Random(0x553b_9e07_42ca_613d);
    for trial in 0..128 {
        let mut initial = [0u8; 512];
        for v in &mut initial { *v = state.next() as u8; }
        let mut batch = Vec::new();
        for tag in 0..(16 + trial) {
            let previous: Option<&Write> = batch.last();
            let destination = match state.next() % 5 {
                0 => previous.map_or(0, |w| w.destination),
                1 => 128 + state.next()%12,
                2 => state.next()%32 * 16,
                _ => state.next()%512,
            };
            let len = (state.next()%81).min(512-destination);
            batch.push(Write {destination, len, source:state.next()%4096, tag:tag as u32});
        }
        check_batch(&batch,&initial);
    }
}

#[test]
fn submission_boundaries_preserve_each_intermediate_observer() {
    let mut stock = [0xa5; 64];
    let mut filtered = stock;
    let mut next_tag = 100;
    for ranges in [
        vec![(0,24), (8,16), (32,8)],
        vec![(0,8), (8,8), (16,8), (32,8)],
        vec![(1,23), (0,12), (12,12), (44,4)],
    ] {
        let mut batch = writes(&ranges);
        for w in &mut batch { next_tag += 1; w.tag = next_tag; }
        let kept = check_batch(&batch, &stock);
        execute(&mut stock,&batch);
        execute(&mut filtered,&kept);
        // A submitted GPU observer may read here before the next batch exists.
        assert_eq!(stock,filtered);
        // A GPU writer can also change the destination between submissions.
        filtered[7] ^= 0xc3;
        stock[7] ^= 0xc3;
    }
}

#[test]
fn overflow_in_any_write_preserves_the_entire_input_batch() {
    for (destination,source) in [(u64::MAX-1,0), (0,u64::MAX-1)] {
        for place in [0,2,4] {
            let mut batch = writes(&[(0,8),(0,8),(18,7),(18,7)]);
            batch.insert(place,Write {destination,source,len:2,tag:89});
            let original = batch.clone();
            let counts = remove_overwritten(&mut batch,Write::range);
            assert!(counts.invalid_bounds);
            assert_eq!((counts.skipped_writes,counts.skipped_bytes),(0,0));
            assert_eq!(batch,original);
        }
    }
    let mut edges = writes(&[(u64::MAX-8,8),(u64::MAX-8,4),(u64::MAX-4,4),(u64::MAX,0)]);
    edges[0].source = u64::MAX-8;
    edges[3].source = u64::MAX;
    let original = edges.clone();
    let counts = remove_overwritten(&mut edges,Write::range);
    assert!(!counts.invalid_bounds);
    assert_eq!(edges,&original[1..]);
}

#[test]
#[ignore = "CPU microbenchmark; run in release mode with --ignored --nocapture"]
fn benchmark_overwrite_filter_ns_per_input_write() {
    use std::hint::black_box;
    use std::time::{Duration, Instant};

    for &size in &[8usize,128,1024] {
        for &pattern in &["disjoint", "clustered rewrites", "staggered overlaps"] {
            let mut random = Random(919);
            let template: Vec<_> = (0..size).map(|i| {
                let destination = match pattern {
                    "disjoint" => i as u64 * 256,
                    "clustered rewrites" => (random.next()%((size as u64/4).max(2))) * 256,
                    _ => (i as u64/4)*192 + random.next()%128,
                };
                Write {destination, source:i as u64*512, len:128, tag:i as u32}
            }).collect();
            let mut buffers = vec![template.clone();16];
            let mut measured = Duration::ZERO;
            let mut passes = 0u64;
            let mut skipped = 0u64;
            while measured < Duration::from_millis(35) {
                for batch in &mut buffers { batch.clone_from(&template); }
                let before = Instant::now();
                for batch in &mut buffers {
                    let stats = remove_overwritten(black_box(batch),Write::range);
                    skipped += black_box(stats.skipped_writes);
                }
                measured += before.elapsed();
                passes += buffers.len() as u64;
            }
            let writes = passes * size as u64;
            println!("{pattern}, {size} writes/batch: {:.1} ns/input write, {:.1}% removed ({passes} batches)",
                     measured.as_secs_f64()*1e9/writes as f64,100.0*skipped as f64/writes as f64);
        }
    }
}
