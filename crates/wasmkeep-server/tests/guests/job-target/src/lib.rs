use wasmkeep_sdk::http::{self, IncomingRequest, Method, ResponseOutparam};
use wasmkeep_sdk::{Actor, storage};

struct Target;

impl Actor for Target {
    fn on_init() -> Result<(), String> {
        storage::exec("CREATE TABLE IF NOT EXISTS calls(body TEXT)", &[])
            .map(drop)
            .map_err(|e| e.to_string())
    }
}

impl http::Guest for Target {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let path = request.path_with_query().unwrap_or_default();
        if path == "/calls" {
            let rows = storage::query("SELECT body FROM calls ORDER BY rowid", &[]).unwrap();
            let values: Vec<_> = rows.values.iter().map(|r| r[0].as_str().unwrap()).collect();
            return http::respond(
                out,
                200,
                "application/json",
                format!("[{}]", values.join(",")).as_bytes(),
            );
        }
        assert!(wasmkeep_sdk::env::get("WASMKEEP_HOST_JOB").is_none());
        assert!(request.headers().get("x-wasmkeep-job-sequence").is_empty());
        assert!(matches!(request.method(), Method::Post));
        let text = String::from_utf8(http::read_body(&request, 1024).unwrap()).unwrap();
        let name = text
            .strip_prefix(r#"{"job":""#)
            .unwrap()
            .split('"')
            .next()
            .unwrap();
        assert_eq!(
            request.headers().get("x-wasmkeep-caller"),
            [format!("default/_jobs/{name}").into_bytes()]
        );
        assert!(matches!(
            wasmkeep_sdk::caller(&request),
            wasmkeep_sdk::Caller::Actor(a) if a.class == "_jobs" && a.name == name
        ));
        // Let the cluster test kill the scheduler after this write.
        // The next planned call must still be able to finish.
        let hold = path == "/hold-manual" && text.contains(r#""manual":true"#);
        storage::exec_durable("INSERT INTO calls VALUES (?)", &[text.into()]).unwrap();
        match path.as_str() {
            "/wait" => std::thread::sleep(std::time::Duration::from_millis(700)),
            "/cut" => return,
            "/trap" => panic!("target trapped"),
            _ if hold => std::thread::sleep(std::time::Duration::from_secs(30)),
            "/never" => loop {
                std::thread::sleep(std::time::Duration::from_secs(60));
            },
            "/fail" => return http::respond(out, 500, "text/plain", b"private failure"),
            "/large" => return http::respond(out, 200, "text/plain", &vec![b'x'; 1 << 20]),
            _ => {}
        }
        http::respond(out, 200, "text/plain", b"private answer");
    }
}
wasmkeep_sdk::export!(Target);
