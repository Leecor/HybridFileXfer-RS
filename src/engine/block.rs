//! FileBlock 与缓冲池（规格 §3.1/§3.4/§4.7；FileBlock.java、HFXClient.java:109-128）。
//!
//! FileBlock 复刻要点：
//! - `BLOCK_SIZE = 1MB`；块起始偏移 = `BLOCK_SIZE * index`；
//! - 排序键 `(fileIndex, index)` 升序（compareTo）；
//! - 特殊块 `fileIndex == -1`（END_POINT/INTERRUPT/READ_ERROR/WRITE_ERROR，
//!   ReadFileCall.java:13-16）；Java 用引用相等 `==` 区分，Rust 按 `file_index == -1`
//!   加 path 判定；
//! - `getLength()`：data 为 None → -1，否则数据长度（Java 为 ByteBuffer.position()）；
//! - `calcBlockCount()`：`totalSize / BLOCK_SIZE + 1`（Java 中为死代码，保留忠实实现）。
//!
//! 缓冲池复刻要点（Java `LinkedBlockingDeque<ByteBuffer>`，HFXClient.buffers）：
//! - 全局 N 个 1MB 区块（N = bufferCount，握手时确定）；
//! - `take()` 池空即阻塞（天然背压/流控，池大小 = 窗口）；
//! - `recycle()` 归还并唤醒；`clear()` 对应 freeBuffers()（OOM 路径）。
//! - Rust 实现：`Mutex<Vec<Vec<u8>>>` + 1 个 Condvar（规格 §3.1 允许的实现方式）。
//!
//! 区块容量约定：池内区块 capacity 恒 ≥ BLOCK_SIZE（`Vec::truncate` 不缩容量）；
//! 取用方按 `resize` 调整逻辑长度后填充（T9 读线程约定）。

use std::cmp::Ordering;
use std::sync::{Condvar, Mutex};

/// 块大小 1MB（FileBlock.java:7）。
pub const BLOCK_SIZE: usize = 1024 * 1024;

/// 文件块（Java FileBlock 等价）。
#[derive(Debug)]
pub struct FileBlock {
    pub is_file: bool,
    pub file_index: i32,
    pub path: String,
    pub last_modified: i64,
    pub total_size: i64,
    pub index: i32,
    pub data: Option<Vec<u8>>,
}

impl FileBlock {
    pub fn new(
        is_file: bool,
        file_index: i32,
        path: impl Into<String>,
        last_modified: i64,
        total_size: i64,
        index: i32,
        data: Option<Vec<u8>>,
    ) -> Self {
        Self {
            is_file,
            file_index,
            path: path.into(),
            last_modified,
            total_size,
            index,
            data,
        }
    }

    /// 块起始偏移 = BLOCK_SIZE * index（FileBlock.java:27-29）。
    pub fn get_start_position(&self) -> i64 {
        BLOCK_SIZE as i64 * self.index as i64
    }

    /// `totalSize / BLOCK_SIZE + 1`（Java 死代码，忠实保留）。
    #[allow(dead_code)] // 仅单元测试使用；生产路径与 Java 同为死代码
    pub fn calc_block_count(&self) -> i64 {
        self.total_size / BLOCK_SIZE as i64 + 1
    }

    #[allow(dead_code)] // 仅单元测试使用
    pub fn is_file(&self) -> bool {
        self.is_file
    }

    pub fn is_directory(&self) -> bool {
        !self.is_file
    }

    /// data 为 None → -1；否则数据长度（对应 Java `data.position()`）。
    pub fn get_length(&self) -> i64 {
        match &self.data {
            Some(data) => data.len() as i64,
            None => -1,
        }
    }

    /// 特殊块判定（fileIndex == -1）。
    #[allow(dead_code)] // 仅单元测试使用；生产路径按 path 字面量判定
    pub fn is_special(&self) -> bool {
        self.file_index == -1
    }
}

/// 排序键 (fileIndex, index) 升序（FileBlock.compareTo）。
impl PartialEq for FileBlock {
    fn eq(&self, other: &Self) -> bool {
        self.file_index == other.file_index && self.index == other.index
    }
}

impl Eq for FileBlock {}

impl PartialOrd for FileBlock {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for FileBlock {
    fn cmp(&self, other: &Self) -> Ordering {
        self.file_index
            .cmp(&other.file_index)
            .then_with(|| self.index.cmp(&other.index))
    }
}

// ---------------------------------------------------------------------------
// 特殊块（ReadFileCall.java:13-16）
// ---------------------------------------------------------------------------

fn special(path: &str) -> FileBlock {
    FileBlock::new(true, -1, path, 0, 0, -1, None)
}

pub fn end_point() -> FileBlock {
    special("END_POINT")
}

pub fn interrupt() -> FileBlock {
    special("INTERRUPT")
}

pub fn read_error() -> FileBlock {
    special("READ_ERROR")
}

pub fn write_error() -> FileBlock {
    special("WRITE_ERROR")
}

// ---------------------------------------------------------------------------
// 缓冲池
// ---------------------------------------------------------------------------

/// 全局缓冲池：N 个 1MB 区块；take 阻塞（流控）、recycle 归还、clear 清空。
#[derive(Debug)]
pub struct BufferPool {
    free: Mutex<Vec<Vec<u8>>>,
    available: Condvar,
}

impl BufferPool {
    /// 预填 size 个 1MB 区块（对应握手后初始化 bufferCount 个区块）。
    pub fn new(size: usize) -> Self {
        let mut free = Vec::with_capacity(size);
        for _ in 0..size {
            free.push(vec![0u8; BLOCK_SIZE]);
        }
        Self {
            free: Mutex::new(free),
            available: Condvar::new(),
        }
    }

    /// 取一个区块；池空即阻塞（背压/流控）。返回区块 capacity ≥ BLOCK_SIZE。
    pub fn take(&self) -> Vec<u8> {
        let mut free = self.free.lock().unwrap_or_else(|e| e.into_inner());
        while free.is_empty() {
            free = self.available.wait(free).unwrap_or_else(|e| e.into_inner());
        }
        free.pop().expect("non-empty checked above")
    }

    /// 归还区块并唤醒一个等待者。
    pub fn recycle(&self, buffer: Vec<u8>) {
        self.free.lock().unwrap_or_else(|e| e.into_inner()).push(buffer);
        self.available.notify_one();
    }

    /// 池中可用区块数。
    #[allow(dead_code)] // 仅单元测试使用（断言池回收状态）
    pub fn len(&self) -> usize {
        self.free.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    #[allow(dead_code)] // 仅单元测试使用
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 清空全池（对应 HFXClient.freeBuffers()，OOM 路径）。
    pub fn clear(&self) {
        self.free.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;

    #[test]
    fn block_ordering_is_file_index_then_index() {
        let a = FileBlock::new(true, 1, "a", 0, 0, 0, None);
        let b = FileBlock::new(true, 1, "b", 0, 0, 1, None);
        let c = FileBlock::new(true, 2, "c", 0, 0, 0, None);
        assert!(a < b);
        assert!(b < c);
        let mut blocks = [c, a, b];
        blocks.sort();
        assert_eq!(
            blocks.iter().map(|x| x.file_index).collect::<Vec<_>>(),
            [1, 1, 2]
        );
        assert_eq!(blocks[0].index, 0);
        assert_eq!(blocks[1].index, 1);
    }

    #[test]
    fn start_position_and_block_count() {
        let b = FileBlock::new(true, 0, "f", 0, 5, 3, Some(vec![0u8; 10]));
        assert_eq!(b.get_start_position(), 3 * (BLOCK_SIZE as i64));
        // totalSize=5 → 5/1MB + 1 = 1
        assert_eq!(b.calc_block_count(), 1);
        let big = FileBlock::new(true, 0, "f", 0, (BLOCK_SIZE as i64) + 1, 0, None);
        // totalSize=1MB+1 → 1 + 1 = 2（Java 公式：整除后 +1）
        assert_eq!(big.calc_block_count(), 2);
    }

    #[test]
    fn length_and_special_flags() {
        let empty = FileBlock::new(true, 0, "f", 0, 0, 0, None);
        assert_eq!(empty.get_length(), -1);
        let zero_len = FileBlock::new(true, 0, "f", 0, 0, 0, Some(vec![]));
        assert_eq!(zero_len.get_length(), 0);
        let dir = FileBlock::new(false, 0, "d", 0, 0, 0, None);
        assert!(dir.is_directory());
        assert!(!dir.is_file());

        let ep = end_point();
        assert!(ep.is_special());
        assert_eq!(ep.path, "END_POINT");
        assert_eq!(ep.data, None);
        assert_eq!(interrupt().path, "INTERRUPT");
        assert_eq!(read_error().path, "READ_ERROR");
        assert_eq!(write_error().path, "WRITE_ERROR");
    }

    #[test]
    fn pool_take_recycle_flow_control() {
        let pool = Arc::new(BufferPool::new(2));
        assert_eq!(pool.len(), 2);
        let b1 = pool.take();
        assert_eq!(b1.len(), BLOCK_SIZE);
        let b2 = pool.take();
        assert_eq!(b2.len(), BLOCK_SIZE);
        assert!(pool.is_empty());

        // 池空 → take 阻塞；归还后解锁
        let (tx, rx) = std::sync::mpsc::channel();
        let p = Arc::clone(&pool);
        let handle = std::thread::spawn(move || {
            let buf = p.take();
            tx.send(buf).unwrap();
        });
        std::thread::sleep(Duration::from_millis(50));
        assert!(rx.try_recv().is_err()); // 仍在阻塞
        pool.recycle(vec![7u8; BLOCK_SIZE]);
        let got = rx.recv().unwrap();
        handle.join().unwrap();
        assert_eq!(got.len(), BLOCK_SIZE);
        assert!(pool.is_empty()); // 归还的区块被阻塞线程取走 → 池回到 0
    }

    #[test]
    fn pool_clear_empties() {
        let pool = BufferPool::new(3);
        pool.clear();
        assert!(pool.is_empty());
        assert_eq!(pool.len(), 0);
    }
}