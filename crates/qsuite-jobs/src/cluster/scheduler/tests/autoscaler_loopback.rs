use super::autoscaler_demand::start_loopback_ecs;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

#[tokio::test]
async fn chunked_launch_waits_for_eof_and_keeps_the_connection_for_describe() {
    let (endpoint, ecs) = start_loopback_ecs().await;
    let mut stream = TcpStream::connect(endpoint.strip_prefix("http://").unwrap())
        .await
        .unwrap();
    // Expect lets us withhold the final chunk until Hyper polls the request body.
    let headers = concat!(
        "POST /?InstanceType=ecs.g8a.16xlarge&InstanceName=test&HostName=test",
        "&SpotStrategy=SpotAsPriceGo&ClientToken=op HTTP/1.1\r\n",
        "Host: 127.0.0.1\r\nx-acs-action: RunInstances\r\n",
        "Transfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n",
    );
    stream.write_all(headers.as_bytes()).await.unwrap();
    const CONTINUE: &str = "HTTP/1.1 100 Continue\r\n\r\n";
    let mut interim = [0; CONTINUE.len()];
    stream.read_exact(&mut interim).await.unwrap();
    assert_eq!(std::str::from_utf8(&interim).unwrap(), CONTINUE);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 0);

    let rest = concat!(
        "0\r\n\r\n",
        "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n",
        "x-acs-action: DescribeInstances\r\nConnection: close\r\n\r\n",
    );
    stream.write_all(rest.as_bytes()).await.unwrap();
    let mut replies = String::new();
    stream.read_to_string(&mut replies).await.unwrap();
    assert_eq!(replies.matches("HTTP/1.1 200 OK\r\n").count(), 2);
    let (_, body) = replies.rsplit_once("\r\n\r\n").unwrap();
    let listed: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(listed["Instances"]["Instance"][0]["InstanceId"], "i-1");
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);
}
