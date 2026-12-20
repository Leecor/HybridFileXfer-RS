//! 大端字节序编解码原语（对齐 Java nio/DataByteChannel.java）。
//!
//! Java 侧 DataByteChannel 无内部缓冲、逐字段读写；Rust 版保持一致。
//! 所有整数为大端序；bool 占 1 字节（0/非 0）；字符串为 u2 长度前缀 + UTF-8 字节。

use std::io::{self, Read, Write};

/// 在任意 `Read + Write` 流上提供 Java DataInput/DataOutput 等价原语。
pub struct Codec<S: Read + Write> {
    stream: S,
}

impl<S: Read + Write> Codec<S> {
    pub fn new(stream: S) -> Self {
        Self { stream }
    }

    #[allow(dead_code)] // 集成阶段（T16 main 接线）会用到
    pub fn into_inner(self) -> S {
        self.stream
    }

    // ---------- 读 ----------

    /// 读 1 字节；非 0 为 true（对齐 Java `readBoolean() = readByte() != 0`）。
    pub fn read_bool(&mut self) -> io::Result<bool> {
        Ok(self.read_u8()? != 0)
    }

    pub fn read_u8(&mut self) -> io::Result<u8> {
        let mut buf = [0u8; 1];
        self.read_exact(&mut buf)?;
        Ok(buf[0])
    }

    pub fn read_i16(&mut self) -> io::Result<i16> {
        let mut buf = [0u8; 2];
        self.read_exact(&mut buf)?;
        Ok(i16::from_be_bytes(buf))
    }

    /// u2 长度前缀（对齐 Java `readUnsignedShort`，用于 writeUTF/readUTF 的长度字段与握手地址长度）。
    pub fn read_u16(&mut self) -> io::Result<u16> {
        let mut buf = [0u8; 2];
        self.read_exact(&mut buf)?;
        Ok(u16::from_be_bytes(buf))
    }

    pub fn read_i32(&mut self) -> io::Result<i32> {
        let mut buf = [0u8; 4];
        self.read_exact(&mut buf)?;
        Ok(i32::from_be_bytes(buf))
    }

    pub fn read_i64(&mut self) -> io::Result<i64> {
        let mut buf = [0u8; 8];
        self.read_exact(&mut buf)?;
        Ok(i64::from_be_bytes(buf))
    }

    /// u2 长度 + UTF-8 字节（对齐 Java `readUTF`）。
    pub fn read_utf(&mut self) -> io::Result<String> {
        let len = self.read_u16()? as usize;
        self.read_raw_n(len).and_then(|bytes| {
            String::from_utf8(bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
        })
    }

    /// 读 n 个原始字节（握手地址用；对齐 Java `readFully(byte[])`）。
    pub fn read_raw_n(&mut self, n: usize) -> io::Result<Vec<u8>> {
        let mut buf = vec![0u8; n];
        self.read_exact(&mut buf)?;
        Ok(buf)
    }

    /// 对齐 Java `channel.read(ByteBuffer)`：最多读 buf.len() 字节；返回 0 表示流已尽
    /// （Java read 返回 -1）。接收线程 FILE 记录逐次读取并累计 downloadTraffic 用。
    pub fn read_raw(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.stream.read(buf)
    }

    fn read_exact(&mut self, buf: &mut [u8]) -> io::Result<()> {
        self.stream.read_exact(buf).map_err(|e| {
            // 读不满即报 EOF（对齐 Java readFully 抛 EOFException）。
            if e.kind() == io::ErrorKind::UnexpectedEof {
                io::Error::new(io::ErrorKind::UnexpectedEof, "unexpected end of stream (readFully)")
            } else {
                e
            }
        })
    }

    // ---------- 写 ----------

    pub fn write_bool(&mut self, v: bool) -> io::Result<()> {
        self.write_u8(v as u8)
    }

    pub fn write_u8(&mut self, v: u8) -> io::Result<()> {
        self.stream.write_all(&[v])
    }

    pub fn write_i16(&mut self, v: i16) -> io::Result<()> {
        self.stream.write_all(&v.to_be_bytes())
    }

    pub fn write_u16(&mut self, v: u16) -> io::Result<()> {
        self.stream.write_all(&v.to_be_bytes())
    }

    pub fn write_i32(&mut self, v: i32) -> io::Result<()> {
        self.stream.write_all(&v.to_be_bytes())
    }

    pub fn write_i64(&mut self, v: i64) -> io::Result<()> {
        self.stream.write_all(&v.to_be_bytes())
    }

    /// u2 长度 + UTF-8 字节；UTF-8 编码超 65535 字节时返回 Err（对齐 Java
    /// `writeUTF` 抛 `IOException("String too long")`）。
    pub fn write_utf(&mut self, s: &str) -> io::Result<()> {
        let bytes = s.as_bytes();
        if bytes.len() > u16::MAX as usize {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "String too long"));
        }
        self.write_u16(bytes.len() as u16)?;
        self.stream.write_all(bytes)
    }

    pub fn write_raw(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.stream.write_all(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn codec() -> Codec<Cursor<Vec<u8>>> {
        Codec::new(Cursor::new(Vec::new()))
    }

    // 测试辅助：写后归零游标再读（模拟真实流上写读分离的场景）
    impl Codec<Cursor<Vec<u8>>> {
        fn rewind(&mut self) {
            self.stream.set_position(0);
        }
    }

    #[test]
    fn bool_roundtrip() {
        let mut c = codec();
        c.write_bool(true).unwrap();
        c.write_bool(false).unwrap();
        c.rewind();
        assert!(c.read_bool().unwrap());
        assert!(!c.read_bool().unwrap());
        // 任意非 0 字节读作 true（对齐 Java readByte() != 0）
        let mut c2 = Codec::new(Cursor::new(vec![0u8, 0xFF]));
        c2.stream.set_position(1);
        assert!(c2.read_bool().unwrap());
    }

    #[test]
    fn integer_big_endian_bytes() {
        let mut c = codec();
        c.write_u8(0xAB).unwrap();
        c.write_i16(-2).unwrap();
        c.write_u16(0xFFFE).unwrap();
        c.write_i32(1).unwrap();
        c.write_i64(-1).unwrap();
        let bytes = c.stream.get_ref().clone();
        assert_eq!(
            bytes,
            vec![
                0xAB,
                0xFF, 0xFE, // i16 -2 大端
                0xFF, 0xFE, // u16 0xFFFE 大端
                0, 0, 0, 1, // i32 1 大端
                0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, // i64 -1 大端
            ]
        );
    }

    #[test]
    fn integer_roundtrip_edges() {
        let mut c = codec();
        c.write_i16(i16::MIN).unwrap();
        c.write_i16(i16::MAX).unwrap();
        c.write_i32(i32::MIN).unwrap();
        c.write_i32(i32::MAX).unwrap();
        c.write_i64(i64::MIN).unwrap();
        c.write_i64(i64::MAX).unwrap();
        c.rewind();
        assert_eq!(c.read_i16().unwrap(), i16::MIN);
        assert_eq!(c.read_i16().unwrap(), i16::MAX);
        assert_eq!(c.read_i32().unwrap(), i32::MIN);
        assert_eq!(c.read_i32().unwrap(), i32::MAX);
        assert_eq!(c.read_i64().unwrap(), i64::MIN);
        assert_eq!(c.read_i64().unwrap(), i64::MAX);
    }

    #[test]
    fn utf_empty_string() {
        let mut c = codec();
        c.write_utf("").unwrap();
        let bytes = c.stream.get_ref().clone();
        assert_eq!(bytes, vec![0, 0]); // u2 长度 0，无数据字节
        c.rewind();
        assert_eq!(c.read_utf().unwrap(), "");
    }

    #[test]
    fn utf_roundtrip_and_multibyte() {
        let mut c = codec();
        let msg = "正在连接控制通道：192.168.1.114";
        c.write_utf(msg).unwrap();
        c.rewind();
        assert_eq!(c.read_utf().unwrap(), msg);
    }

    #[test]
    fn utf_max_length_ok() {
        let mut c = codec();
        // 65535 字节：用 ASCII 精确控制长度
        let s: String = "a".repeat(65535);
        c.write_utf(&s).unwrap();
        c.rewind();
        assert_eq!(c.read_utf().unwrap().len(), 65535);
    }

    #[test]
    fn utf_too_long_returns_err() {
        let mut c = codec();
        let s: String = "a".repeat(65536);
        let err = c.write_utf(&s).unwrap_err();
        assert_eq!(err.to_string(), "String too long");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn read_eof_half_packet() {
        // 只写 2 字节，读 i32 应报 UnexpectedEof（对齐 Java EOFException）
        let mut c = Codec::new(Cursor::new(vec![0u8, 1]));
        let err = c.read_i32().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        // 读 u16 恰好读满，成功
        let mut c2 = Codec::new(Cursor::new(vec![0u8, 1]));
        assert_eq!(c2.read_u16().unwrap(), 1);
    }

    #[test]
    fn raw_bytes_roundtrip() {
        let mut c = codec();
        c.write_raw(&[0xDE, 0xAD, 0xBE, 0xEF]).unwrap();
        c.rewind();
        assert_eq!(c.read_raw_n(4).unwrap(), vec![0xDE, 0xAD, 0xBE, 0xEF]);
        assert_eq!(c.read_raw_n(0).unwrap(), Vec::<u8>::new()); // 0 长度原始读
    }
}