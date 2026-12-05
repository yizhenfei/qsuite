use qsuite_ingest::{TcpBaoStockClient, baostock_request};
use std::io::{self, Cursor, Read, Write};
pub fn industry_stream() -> TcpBaoStockClient {
    struct Stream(Cursor<Vec<u8>>);
    impl Write for Stream {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> {
            let request = std::str::from_utf8(b).unwrap();
            if !request.contains("logout") {
                assert!(request.contains("query_stock_industry\x01anonymous\x011\x012000\x01\x01"));
            }
            Ok(b.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    impl Read for Stream {
        fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
            self.0.read(b)
        }
    }
    let body = "0\x01ok\x01query_stock_industry\x01anonymous\x011\x012000\x01{\"record\":[[\"2024-01-01\",\"sz.000003\",\"A\",\"J66货币金融服务\",\"证监会行业分类\"],[\"2024-01-01\",\"bj.920001\",\"BJ\",\"\",\"\"]]}\x01\x01\x01updateDate,code,code_name,industry,industryClassification";
    let response = format!("{}<![CDATA[]]>\n", baostock_request("60", body).trim_end());
    TcpBaoStockClient::from_authenticated_stream(Stream(Cursor::new(response.into_bytes())))
}
