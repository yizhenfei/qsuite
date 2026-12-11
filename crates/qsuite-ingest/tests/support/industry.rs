use qsuite_ingest::*;

pub struct IndustrySources;
impl HttpTransport for IndustrySources {
    fn get(&self, url: &str, _: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let body = if url == sw_list_url(IndustryLevel::Sector, 1) {
            r#"{"data":{"count":1,"results":[{"swindexcode":"801780","swindexname":"银行"}]}}"#
        } else if url == sw_list_url(IndustryLevel::Industry, 1) {
            r#"{"data":{"count":1,"results":[{"swindexcode":"801784","swindexname":"股份制银行Ⅱ"}]}}"#
        } else if url == sw_list_url(IndustryLevel::Subindustry, 1) {
            r#"{"data":{"count":1,"results":[{"swindexcode":"857111","swindexname":"全国性股份制银行Ⅲ"}]}}"#
        } else if ["801780", "801784", "857111"]
            .iter()
            .any(|code| url == sw_components_url(code, 1))
        {
            r#"{"data":{"count":1,"next":"http://invalid","results":[{"stockcode":"600000","stockname":"浦发银行","beginningdate":"2021-12-13T08:00:00+08:00"}]}}"#
        } else if url == format!("{SINA_BASE}.getHQNodes") {
            r#"["行情中心",[["申万二级",[["股份制银行Ⅱ","","sw2_480300"]],"","sw2_hy","cn"],["银行","","sw_yx"]]]"#
        } else if url == sina_components_url("sw_yx", 1)
            || url == sina_components_url("sw2_480300", 1)
        {
            r#"[{"symbol":"sh600000"},{"symbol":"bj920001"}]"#
        } else if url == f10_orginfo_page_url(1) {
            r#"{"result":{"pages":1,"data":[{"SECUCODE":"600000.SH","EM2016":"金融-银行-股份制与城商行","INDUSTRYCSRC1":"金融业-货币金融服务"},{"SECUCODE":"600001.SH","EM2016":"钢铁-钢铁-普钢","INDUSTRYCSRC1":null},{"SECUCODE":"920001.BJ","EM2016":"机械-通用设备","INDUSTRYCSRC1":null}]}}"#
        } else {
            return Err(IngestError::InvalidUrl(url.into()));
        };
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body: body.as_bytes().into(),
        })
    }
}
