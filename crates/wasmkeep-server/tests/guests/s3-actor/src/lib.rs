//! The bucket contract in tests/connect_langs.rs.
use wasmkeep_sdk::{
    Actor,
    http::{self, IncomingRequest, ResponseOutparam},
    s3,
};

struct Photos;
impl Actor for Photos {}
const KEY: &str = "a//b +.jpg";

fn answer(q: &str) -> Result<String, s3::Error> {
    Ok(match q {
        "put" | "conflict" | "lost" => {
            let key = if q == "put" { KEY } else { q };
            s3::put(
                "main",
                key,
                b"abc",
                &s3::PutOptions::new().content_type("image/jpeg").if_absent(),
            )?
            .unwrap_or_default()
        }
        "head" => s3::head("main", KEY)?.map_or_else(
            || "none".into(),
            |i| format!("{} {}", i.size, i.content_type.unwrap_or_default()),
        ),
        "get" | "broken" => {
            let key = if q == "get" { KEY } else { q };
            let options = s3::GetOptions {
                range: Some(s3::ByteRange {
                    offset: 1,
                    length: 2,
                }),
                ..Default::default()
            };
            s3::get_with("main", key, &options)?.map_or_else(
                || "none".into(),
                |o| format!("{} {}", o.info.size, String::from_utf8_lossy(&o.body)),
            )
        }
        "list" => {
            let p = s3::list(
                "main",
                "a/",
                &s3::ListOptions {
                    limit: Some(1),
                    ..Default::default()
                },
            )?;
            format!("{} {}", p.entries[0].key, p.next.unwrap_or_default())
        }
        "download" => s3::link_download("main", KEY, &Default::default())?
            .contains("X-Amz-Expires=300&")
            .to_string(),
        "upload" => s3::link_upload("main", KEY, &s3::UploadOptions::new(3, "image/jpeg"))?
            .contains("content-length%3Bcontent-type%3Bhost")
            .to_string(),
        "delete" => {
            s3::delete("main", KEY)?;
            "ok".into()
        }
        _ => "unknown".into(),
    })
}
impl http::Guest for Photos {
    fn handle(request: IncomingRequest, out: ResponseOutparam) {
        let path = request.path_with_query().unwrap_or_default();
        let q = path
            .split('?')
            .next()
            .unwrap_or_default()
            .trim_start_matches("/s3/");
        let text = answer(q).unwrap_or_else(|e| {
            format!(
                "{} {} {}",
                e.kind(),
                e.is_unknown_outcome(),
                e.is_safe_to_retry()
            )
        });
        http::respond(out, 200, "text/plain", text.as_bytes());
    }
}
wasmkeep_sdk::export!(Photos);
