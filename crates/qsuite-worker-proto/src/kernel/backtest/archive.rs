use flate2::{Compression, write::GzEncoder};
use std::io::{self, Write};

#[derive(Default)]
pub(in crate::kernel) struct Archive {
    pub bytes: Vec<u8>,
    lengths: Vec<u32>,
    pending: Vec<u8>,
}

impl Archive {
    fn seal(&mut self) -> io::Result<()> {
        let start = self.bytes.len();
        let mut encoder = GzEncoder::new(&mut self.bytes, Compression::fast());
        encoder.write_all(&self.pending)?;
        encoder.finish()?;
        self.lengths.push((self.bytes.len() - start) as u32);
        self.pending.clear();
        Ok(())
    }

    pub(in crate::kernel) fn finish_file(&mut self) -> io::Result<Vec<u32>> {
        if !self.pending.is_empty() || self.lengths.is_empty() {
            self.seal()?;
        }
        Ok(std::mem::take(&mut self.lengths))
    }
}

impl Write for Archive {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // Writers emit formatted UTF-8 text. Keep every block independently decodable.
        let mut text = std::str::from_utf8(bytes).map_err(io::Error::other)?;
        while !text.is_empty() {
            let mut end = (crate::BACKTEST_CHUNK_SIZE - self.pending.len()).min(text.len());
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            self.pending.extend_from_slice(&text.as_bytes()[..end]);
            text = &text[end..];
            if !text.is_empty() || self.pending.len() == crate::BACKTEST_CHUNK_SIZE {
                self.seal()?;
            }
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    #[test]
    fn independent_files_preserve_unicode_across_chunk_boundaries_and_empty_logs() {
        let mut w = Archive::default();
        let input = format!("{}交易日\n", "a".repeat(crate::BACKTEST_CHUNK_SIZE - 1));
        w.write_all(input.as_bytes()).unwrap();
        let parts = w.finish_file().unwrap();
        let logs = w.finish_file().unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(logs.len(), 1);
        let mut output = String::new();
        let mut rest = &w.bytes[..];
        for size in parts.into_iter().chain(logs) {
            let (block, tail) = rest.split_at(size as usize);
            flate2::read::GzDecoder::new(block)
                .read_to_string(&mut output)
                .unwrap();
            rest = tail;
        }
        assert!(rest.is_empty());
        assert_eq!(output, input);
    }
}
