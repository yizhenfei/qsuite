use qsuite_ingest::*;

pub struct IndustrySources;
impl HttpTransport for IndustrySources {
    fn get(&self, url: &str, _: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let body = if url == sw_list_url(IndustryLevel::Sector, 1) {
            r#"{"data":{"count":1,"results":[{"swindexcode":"801780","swindexname":"银行"}]}}"#
        } else if url == sw_list_url(IndustryLevel::Industry, 1) {
            r#"{"data":{"count":1,"results":[{"swindexcode":"801784","swindexname":"股份制银行Ⅱ"}]}}"#
        } else if url == sw_components_url("801780", 1) || url == sw_components_url("801784", 1) {
            r#"{"data":{"count":1,"next":"http://invalid","results":[{"stockcode":"600000","stockname":"浦发银行","beginningdate":"2021-12-13T08:00:00+08:00"}]}}"#
        } else if url == format!("{SINA_BASE}.getHQNodes") {
            r#"["行情中心",[["申万二级",[["股份制银行Ⅱ","","sw2_480300"]],"","sw2_hy","cn"],["银行","","sw_yx"]]]"#
        } else if url == sina_components_url("sw_yx", 1)
            || url == sina_components_url("sw2_480300", 1)
        {
            r#"[{"symbol":"sh600000"},{"symbol":"bj920001"}]"#
        } else if url == format!("{LEGU_BASE}/sw-industry-overview") {
            r#"<div class="lg-industries-item" id="801780.SI"><span class="lg-industries-item-number">银行(1)</span></div>"#
        } else if url == format!("{LEGU_BASE}/index-composition?industryCode=801780.SI") {
            r#"<table><tr data-stock-code="600000.SH" class="index-basic-composition-item"><td>1</td><td>600000.SH</td><td>A</td><td>1990-12-19</td><td> <a>银行</a> </td></tr></table>"#
        } else if url == f10_industry_url("600001.SH".parse().unwrap()) {
            r#"{"result":{"data":[{"SECUCODE":"600001.SH","EM2016":"钢铁-钢铁-普钢","INDUSTRYCSRC1":null}]}}"#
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
