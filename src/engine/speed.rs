//! 测速线程（SpeedMonitorThread.java 等价，规格 §4.9）。
//!
//! 每秒：对每通道 `reset_current_traffic()`（取出 currentTraffic 并清零，保留
//! totalTraffic），汇总后回调 `on_speed_info(list)`。
//!
//! 设计说明（已声明偏差）：
//! - Java `Thread.sleep(1000)` 硬编码 1 秒；Rust 参数化 interval（可测试性），
//!   T14 传 `Duration::from_secs(1)` 保持行为一致。
//! - Java 以 `isRun + interrupt()` 停止；Rust 以 `Mutex<bool> stopped + Condvar`
//!   实现（wait_timeout 可被 cancel 提前唤醒，语义等价：取消时立即退出、
//!   不再做最后一次汇总）。
//! - Rust 额外提供 `join()`（Java 无调用点，便于确定性收尾）。

use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::engine::{SharedCallback, TransferConnection, TrafficInfo};

/// SpeedMonitorThread 等价。
pub struct SpeedMonitor {
    stopped: Arc<Mutex<bool>>,
    cv: Arc<Condvar>,
    #[allow(dead_code)] // 仅 join()（单元测试收尾）读取；生产路径不 join
    handle: Option<JoinHandle<()>>,
}

impl SpeedMonitor {
    /// 启动测速线程（Java `new SpeedMonitorThread(...).start()` 等价）。
    ///
    /// `interval`：汇总周期。Java 硬编码 1000ms；T14 传 1s（已声明偏差：
    /// 参数化仅为可测试性）。
    pub fn spawn(
        connections: Vec<Arc<TransferConnection>>,
        callback: SharedCallback,
        interval: Duration,
    ) -> Self {
        let stopped = Arc::new(Mutex::new(false));
        let cv = Arc::new(Condvar::new());
        let handle = {
            let stopped = Arc::clone(&stopped);
            let cv = Arc::clone(&cv);
            thread::spawn(move || run_loop(connections, callback, interval, stopped, cv))
        };
        Self {
            stopped,
            cv,
            handle: Some(handle),
        }
    }

    /// cancel() 等价：isRun=false + interrupt()（提前唤醒等待，不再汇总）。
    pub fn cancel(&self) {
        *self.stopped.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.cv.notify_all();
    }

    /// 等待线程退出（Java 无对应调用；Rust 便利方法，T14 可选用）。
    #[allow(dead_code)] // 仅单元测试使用；main.rs 不 join 测速线程（Java 亦不 join）
    pub fn join(&mut self) {
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// 线程主体：`while (isRun) { sleep(1000); 汇总; callback }` 等价。
fn run_loop(
    connections: Vec<Arc<TransferConnection>>,
    callback: SharedCallback,
    interval: Duration,
    stopped: Arc<Mutex<bool>>,
    cv: Arc<Condvar>,
) {
    let mut guard = stopped.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        // 对应 Java Thread.sleep(1000)：等待周期；cancel 可提前唤醒。
        loop {
            if *guard {
                return; // isRun=false → 退出（不做最后一次汇总，对齐 Java）
            }
            let (g, timed_out) = cv
                .wait_timeout(guard, interval)
                .unwrap_or_else(|e| e.into_inner());
            guard = g;
            if timed_out.timed_out() {
                break; // 周期到 → 汇总
            }
            // 被提前唤醒：回到顶部复查 stopped（cancel → return）
        }
        drop(guard);

        // 汇总各通道当前流量并回调（resetCurrentTrafficInfo 等价）
        let list: Vec<TrafficInfo> = connections
            .iter()
            .map(|c| c.reset_current_traffic())
            .collect();
        callback.on_speed_info(&list);

        guard = stopped.lock().unwrap_or_else(|e| e.into_inner());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    use crate::engine::TransferFileCallback;

    /// 仅统计 on_speed_info 的回调（其余方法不可达）。内部持有 Arc 计数器，
    /// 回调按值移入线程后仍可断言。
    #[derive(Clone)]
    struct CountingCallback {
        count: Arc<AtomicUsize>,
        snapshots: Arc<Mutex<Vec<Vec<TrafficInfo>>>>,
    }

    impl CountingCallback {
        fn new() -> Self {
            Self {
                count: Arc::new(AtomicUsize::new(0)),
                snapshots: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    impl TransferFileCallback for CountingCallback {
        fn on_file_uploading(&self, _: &str, _: &str, _: i64, _: i64) {}
        fn on_file_downloading(&self, _: &str, _: &str, _: i64, _: i64) {}
        fn on_speed_info(&self, list: &[TrafficInfo]) {
            self.count.fetch_add(1, Ordering::SeqCst);
            self.snapshots.lock().unwrap().push(list.to_vec());
        }
        fn on_channel_complete(&self, _: &str, _: i64, _: i64) {}
        fn on_channel_error(&self, _: &str, _: i32, _: Option<&str>) {}
        fn on_read_file_error(&self, _: &str) {}
        fn on_write_file_error(&self, _: &str) {}
        fn on_complete(&self, _: bool, _: i64, _: i64) {}
        fn on_incomplete(&self) {}
    }

    fn wait_for_count(count: &AtomicUsize, target: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while count.load(Ordering::SeqCst) < target && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn aggregates_current_traffic_and_resets_it() {
        let c0 = Arc::new(TransferConnection::new("UL_0"));
        let c1 = Arc::new(TransferConnection::new("DL_1"));
        c0.add_uploaded_bytes(100);
        c1.add_downloaded_bytes(50);

        let cb = CountingCallback::new();
        let count = Arc::clone(&cb.count);
        let snaps = Arc::clone(&cb.snapshots);
        let mut mon = SpeedMonitor::spawn(
            vec![Arc::clone(&c0), Arc::clone(&c1)],
            Arc::new(cb) as SharedCallback,
            Duration::from_millis(20),
        );

        wait_for_count(&count, 2);
        mon.cancel();
        mon.join();

        let snaps = snaps.lock().unwrap();
        assert!(snaps.len() >= 2);
        // 第一次汇总：取出各自 currentTraffic
        assert_eq!(snaps[0][0], TrafficInfo { upload_traffic: 100, download_traffic: 0 });
        assert_eq!(snaps[0][1], TrafficInfo { upload_traffic: 0, download_traffic: 50 });
        // 第二次汇总：已清零（current 取出即清零）
        assert_eq!(snaps[1][0], TrafficInfo::default());
        assert_eq!(snaps[1][1], TrafficInfo::default());

        // totalTraffic 保留（reset 不清 total）
        assert_eq!(c0.total_traffic().upload_traffic, 100);
        assert_eq!(c1.total_traffic().download_traffic, 50);
    }

    #[test]
    fn cancel_stops_without_extra_aggregation() {
        let c0 = Arc::new(TransferConnection::new("UL_0"));
        let cb = CountingCallback::new();
        let count = Arc::clone(&cb.count);
        let mut mon = SpeedMonitor::spawn(
            vec![Arc::clone(&c0)],
            Arc::new(cb) as SharedCallback,
            Duration::from_millis(20),
        );

        // 运行一段时间后取消
        thread::sleep(Duration::from_millis(100));
        mon.cancel();
        mon.join();
        let after_cancel = count.load(Ordering::SeqCst);
        assert!(after_cancel >= 1, "取消前应至少汇总一次");

        // 取消后再加流量：不应再有回调（线程已退出）
        c0.add_uploaded_bytes(999);
        thread::sleep(Duration::from_millis(80));
        assert_eq!(count.load(Ordering::SeqCst), after_cancel);
        assert_eq!(c0.total_traffic().upload_traffic, 999);
    }
}