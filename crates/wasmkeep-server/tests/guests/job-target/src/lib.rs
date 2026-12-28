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
        assert_eq!(
            request.headers().get("x-wasmkeep-caller"),
            [b"default/wk-jobs/main"]
        );
        assert!(matches!(request.method(), Method::Post));
        let text = String::from_utf8(http::read_body(&request, 1024).unwrap()).unwrap();
        storage::exec_durable("INSERT INTO calls VALUES (?)", &[text.into()]).unwrap();
        match path.as_str() {
            "/cut" => return,
            "/trap" => panic!("target trapped"),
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
