//! GPU integration fixture. Both native commands really copy bytes; neither
//! is represented as a title shader, dispatch or draw.
use crate::dispatch_deps::{self, Access};
use crate::host::{host, transition};
use crate::hostmem::Pool;
use windows::Win32::Foundation::{CloseHandle, WAIT_OBJECT_0};
use windows::Win32::Graphics::Direct3D12::*;
use windows::Win32::Graphics::Dxgi::{
    CreateDXGIFactory2, DXGI_ADAPTER_FLAG_SOFTWARE, DXGI_CREATE_FACTORY_FLAGS, IDXGIAdapter1, IDXGIFactory4,
};
use windows::Win32::System::Threading::{CreateEventW, WaitForSingleObject};
use windows::core::Interface;

#[test]
#[ignore = "requires hardware D3D12 and unique LARP_DISPATCH_DEPS path"]
fn dependency_queries_land_with_the_expected_bytes() {
    let path = std::env::var_os("LARP_DISPATCH_DEPS").expect("trace path");
    assert!(!std::path::Path::new(&path).exists(), "use a new trace file");
    let guard = dispatch_deps::start();
    let host = host().expect("CNF hardware D3D12 host");
    let list = host.new_list().unwrap();
    list.deps.select_for_test(127);
    let n = 4096;
    let expected: Vec<u8> = (0..n).map(|i| (i * 29 + i / 13) as u8).collect();
    let (src, ptr) = host.upload_buffer(Pool::Upload, n as u64).unwrap();
    let temp = host.uav_buffer(Pool::Upload, n as u64).unwrap();
    let dst = host.read_back_buffer(Pool::ReadBack, n as u64).unwrap();
    let resource = |r: &ID3D12Resource, mode| Access {
        object: r.as_raw() as u64, start: 0, len: n as u64, mode,
    };
    // SAFETY: the fixture owns all three 4 KiB buffers. The upload is mapped.
    // Both copied ranges fit. The explicit transition changes the temporary
    // buffer from promoted COPY_DEST to COPY_SOURCE before its second use.
    unsafe {
        std::ptr::copy_nonoverlapping(expected.as_ptr(), ptr, n);
        src.Unmap(0, None);
        crate::cardzones::own(&list, "dependency fixture copies");
        let first = dispatch_deps::begin(&list, "fixture_producer_copy", 0, vec![resource(&src,1),resource(&temp,2)], 0);
        assert!(first.is_some());
        list.list.CopyBufferRegion(&temp, 0, &src, 0, n as u64);
        dispatch_deps::end(&list, first);
        list.list.ResourceBarrier(&[transition(&temp, D3D12_RESOURCE_STATE_COPY_DEST, D3D12_RESOURCE_STATE_COPY_SOURCE)]);
        dispatch_deps::ordering_boundary(&list);
        let second = dispatch_deps::begin(&list, "fixture_consumer_copy", 0, vec![resource(&temp,1),resource(&dst,2)], 0);
        assert!(second.is_some());
        list.list.CopyBufferRegion(&dst, 0, &temp, 0, n as u64);
        dispatch_deps::end(&list, second);
        list.close();
        let factory: IDXGIFactory4 = CreateDXGIFactory2(DXGI_CREATE_FACTORY_FLAGS(0)).unwrap();
        let adapter: IDXGIAdapter1 = factory.EnumAdapterByLuid(host.device.GetAdapterLuid()).unwrap();
        let desc = adapter.GetDesc1().unwrap();
        assert_eq!(desc.Flags & DXGI_ADAPTER_FLAG_SOFTWARE.0 as u32, 0, "hardware adapter required");
        eprintln!("adapter {}", String::from_utf16_lossy(&desc.Description).trim_end_matches('\0'));
        let queue: ID3D12CommandQueue = host.device.CreateCommandQueue(&D3D12_COMMAND_QUEUE_DESC {
            Type: D3D12_COMMAND_LIST_TYPE_DIRECT, ..Default::default()
        }).unwrap();
        let fence: ID3D12Fence = host.device.CreateFence(0, D3D12_FENCE_FLAG_NONE).unwrap();
        let event = CreateEventW(None, false, false, None).unwrap();
        dispatch_deps::will_submit(&list);
        queue.ExecuteCommandLists(&[Some(list.list.cast().unwrap())]);
        queue.Signal(&fence, 1).unwrap();
        fence.SetEventOnCompletion(1, event).unwrap();
        assert_eq!(WaitForSingleObject(event, 10_000), WAIT_OBJECT_0);
        CloseHandle(event).unwrap();
        host.device.GetDeviceRemovedReason().unwrap();
        crate::cardzones::landed(0, &list, crate::cardzones::sent_at());
        let mut out = std::ptr::null_mut();
        dst.Map(0, Some(&D3D12_RANGE { Begin: 0, End: n }), Some(&mut out)).unwrap();
        assert_eq!(std::slice::from_raw_parts(out as *const u8, n), expected);
        dst.Unmap(0, Some(&D3D12_RANGE { Begin: 0, End: 0 }));
    }
    drop(guard);
    let csv = std::fs::read_to_string(path).unwrap();
    let row = |kind: &str| csv.lines().map(|s| s.split(',').collect::<Vec<_>>()).find(|cols| cols.get(5) == Some(&kind)).unwrap();
    let a = row("fixture_producer_copy");
    let b = row("fixture_consumer_copy");
    let num = |v: &str| v.parse::<u64>().unwrap();
    assert_eq!(a[0], "127");
    assert_eq!(a[3], b[3], "same recording");
    assert!(num(a[9]) > 0 && num(a[9]) <= num(a[10]), "GPU recording anchor");
    assert!(num(a[10]) <= num(a[11]) && num(a[11]) <= num(b[10]) && num(b[10]) <= num(b[11]));
    assert!(num(a[12]) > 0 && num(b[11]) > num(a[10]));
    assert_eq!(row("list_end")[8], "0", "no lost commands");
    assert_eq!(row("trace_end")[14], "0", "no lost batches");
    let id = format!("{:x}:0:1000:", temp.as_raw() as usize);
    assert!(a[13].contains(&format!("{id}2")) && b[13].contains(&format!("{id}1")));
    eprintln!("4096 bytes verified, GPU ticks {}..{}..{}..{}, frequency {} Hz", a[10],a[11],b[10],b[11],a[12]);
}
