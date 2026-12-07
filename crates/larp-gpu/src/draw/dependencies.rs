//! Read-only binding snapshots at native draw/dispatch boundaries.
//! Object 0 denotes the title's byte address space. Object 1 denotes a
//! logical acceleration structure at its title address. Other objects are
//! title resource handles within this recording, never dereferenced here.
#[cfg(test)]
mod gpu_smoke;
use super::{DEPTH_READ, HostList, Root, RootType, State, This, View};
use crate::dispatch_deps::{self, Access};

const READ: u8 = 1;
const READ_WRITE: u8 = 3;
const LIMIT: usize = 128;
const IMPLICIT_HOST_AND_ALIAS: u32 = 1;
const UNRESOLVED: u32 = 2;
const DYNAMIC: u32 = 4;
const TRUNCATED: u32 = 8;
const ACCELERATION_STRUCTURE: u32 = 16;
const HOST_VARIANT: u32 = 32;

struct Bindings {
    accesses: Vec<Access>,
    unknown: u32,
    descriptors: usize,
}

impl Bindings {
    fn access(&mut self, object: u64, start: u64, len: u64, mode: u8) {
        if len == 0 || (object < 2 && start == 0) {
            self.unknown |= UNRESOLVED;
        } else if self.accesses.len() < LIMIT {
            self.accesses.push(Access { object, start, len, mode });
        } else {
            self.unknown |= TRUNCATED;
        }
    }

    fn object(&mut self, object: usize, mode: u8) {
        if object > 1 {
            self.access(object as u64, 0, u64::MAX, mode);
        } else {
            self.unknown |= UNRESOLVED;
        }
    }

    fn descriptor(&mut self, table: u64, entry: u32) {
        if self.descriptors == LIMIT {
            self.unknown |= TRUNCATED;
            return;
        }
        self.descriptors += 1;
        let Some(view) = crate::descriptor::trace_table_view(table, entry) else {
            self.unknown |= UNRESOLVED;
            return;
        };
        if let Some(at) = crate::bvh::structure_view(&view) {
            self.unknown |= ACCELERATION_STRUCTURE;
            self.access(1, at, 1, READ);
            return;
        }
        match view {
            View::Constant(at, len) => self.access(0, at, u64::from(len), READ),
            View::Shader(r, _) => self.object(r, READ),
            View::Unordered(r, counter, _) => {
                self.object(r, READ_WRITE);
                if counter != 0 {
                    self.object(counter, READ_WRITE);
                }
            }
            View::Placed(uav, ref resource, ref desc) => {
                // Placed views embed their address/shape in the descriptor;
                // buffer_range does not dereference a resource for this kind.
                if let Some((at, len)) = crate::descriptor::host::buffer_range(&view) {
                    self.access(0, at, len, if uav { READ_WRITE } else { READ });
                } else {
                    let at = u64::from(desc[10]) | u64::from(desc[11]) << 32;
                    // The placed texture envelope is an alias candidate.
                    // Per-mip residency, cast views and tiled subresources
                    // can change which physical bytes this command touches.
                    if resource[0] != 1 && !crate::mips::is_handle(at) &&
                        let Some(len) = crate::resource::placed_bytes(resource) {
                        self.access(0, at, len, if uav { READ_WRITE } else { READ });
                    }
                    self.unknown |= UNRESOLVED;
                }
            }
            View::Sampler(_) | View::ConsoleSampler(_) => {}
        }
    }
}

impl State {
    pub(super) fn begin_dependencies(
        &self, list: &HostList, kind: &'static str, compute: bool, indexed: bool,
        indirect: Option<(u64, u64, Option<u64>)>, work: &[u64],
    ) -> Option<u32> {
        if !dispatch_deps::sampled(list) {
            return None;
        }
        let work = if work.is_empty() { 0 } else { dispatch_deps::work_tag(work) };
        let mut b = Bindings { accesses: Vec::new(), unknown: IMPLICIT_HOST_AND_ALIAS, descriptors: 0 };
        let Some(p) = crate::pipeline::recorded_pipeline(self.pipeline as This, self.host_pipeline) else {
            return dispatch_deps::begin_with_work(list, kind, 0, b.accesses, b.unknown | UNRESOLVED | HOST_VARIANT, work);
        };
        let roots = self.roots_ref(compute);
        for stage in &p.stages {
            if stage.walks_listed || stage.heap_structures || stage.plan.structure_user.iter().any(Option::is_some) {
                b.unknown |= ACCELERATION_STRUCTURE;
            }
            for &(slot, dword) in stage.plan.structure_user.iter().flatten() {
                let Some(&Root::Table(table)) = roots.get(usize::from(slot)) else {
                    b.unknown |= UNRESOLVED;
                    continue;
                };
                // The lookup used by State::structure_view_address, bounded
                // here to full descriptors in the heap. Child BLAS reads
                // remain implicit even when the TLAS identity is known.
                if dword % 8 == 0 {
                    b.descriptor(table, dword / 8);
                } else {
                    b.unknown |= UNRESOLVED;
                }
            }
            for (views, mode) in [(&stage.root_cbvs, READ), (&stage.root_srvs, READ), (&stage.root_uavs, READ_WRITE)] {
                for &(slot, _) in views {
                    if slot >= larp_shader::emit::sites::SLOT_RTAS {
                        b.unknown |= DYNAMIC;
                    } else if let Some(&Root::View(at, size)) = roots.get(usize::from(slot)) {
                        b.access(0, at, size, mode);
                    } else {
                        b.unknown |= UNRESOLVED;
                    }
                }
            }
            for plan in &stage.plan.tables {
                let Some(&Root::Table(table)) = roots.get(usize::from(plan.slot)) else {
                    b.unknown |= UNRESOLVED;
                    continue;
                };
                if plan.every_slot || !plan.halves.is_empty() || !plan.half_dwords.is_empty() {
                    b.unknown |= DYNAMIC;
                }
                for (k, _) in plan.named.iter().enumerate().filter(|(_, ty)| ty.is_some()) {
                    if b.descriptors == LIMIT {
                        b.unknown |= TRUNCATED;
                        break;
                    }
                    b.descriptor(table, k as u32);
                }
                for index in &plan.indexed {
                    if b.descriptors == LIMIT {
                        b.unknown |= TRUNCATED;
                        break;
                    }
                    let value = self.user_value(compute, index.constant_slot, RootType::Constants, index.constant_dword);
                    b.descriptor(table, index.byte_offset.wrapping_add(value.wrapping_shl(index.shift.into())) / 32);
                }
            }
        }
        if !compute {
            for &target in &self.targets {
                b.object(target, READ_WRITE);
            }
            if self.depth != 0 {
                b.object(self.depth, if self.depth_state == DEPTH_READ { READ } else { READ_WRITE });
            }
            for input in &p.inputs {
                if let Some(v) = self.vertex.get(input.slot as usize) {
                    b.access(0, v.address, u64::from(v.size), READ);
                }
            }
            if indexed {
                b.access(0, self.index.address, u64::from(self.index.size), READ);
            }
        }
        if let Some((at, len, count)) = indirect {
            b.access(0, at, len, READ);
            if let Some(at) = count {
                b.access(0, at, 4, READ);
            }
        }
        // Merge identical ranges; RW stays RW when named at multiple stages.
        b.accesses.sort_unstable_by_key(|a| (a.object, a.start, a.len));
        b.accesses.dedup_by(|next, prev| {
            let same = (next.object, next.start, next.len) == (prev.object, prev.start, prev.len);
            if same { prev.mode |= next.mode; }
            same
        });
        let shader = p.stages.iter().find(|s| s.shader.stage == "pixel")
            .or_else(|| p.stages.last()).and_then(|s| s.shader.hash.get(..16))
            .and_then(|s| u64::from_str_radix(s, 16).ok()).unwrap_or(0);
        dispatch_deps::begin_with_work(list, kind, shader, b.accesses, b.unknown, work)
    }
}
