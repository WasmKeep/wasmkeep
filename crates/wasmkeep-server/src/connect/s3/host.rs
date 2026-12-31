//! The actor and front share every method. Only the event context differs.

use super::super::{AppConnectors, Failure, pool};
use super::{Answer, Call, wit};

impl Failure {
    pub(crate) fn into_s3(self) -> wit::Error {
        match self {
            Self::Bucket(status, code) => wit::Error::Bucket(wit::BucketError { status, code }),
            Self::Conflict => wit::Error::Conflict,
            other => wit::Error::Connect(other.into_connect()),
        }
    }
}

pub(crate) async fn call(
    connectors: Option<std::sync::Arc<AppConnectors>>,
    class: &str,
    deadline: tokio::time::Instant,
    binding: &str,
    request: Call,
    timeout: Option<u32>,
) -> Result<Answer, wit::Error> {
    let Some(app) = connectors else {
        return Err(Failure::NotAllowed("no such connection".into()).into_s3());
    };
    match app
        .call(class, deadline, binding, pool::Work::S3(request), timeout)
        .await
    {
        Ok(pool::Answer::S3(a)) => Ok(a),
        Ok(_) => Err(Failure::Unknown("unexpected answer".into()).into_s3()),
        Err(e) => Err(e.into_s3()),
    }
}

macro_rules! methods {
    ($host:ty) => {
        impl wit::Host for $host {
            async fn head(
                &mut self,
                binding: String,
                key: String,
                options: wit::Options,
            ) -> wasmtime::Result<Result<Option<wit::Info>, wit::Error>> {
                self.leaving(wasmkeep_wit::ways_out::S3, "head").await?;
                Ok(self
                    .connect_s3(&binding, Call::Head(key), options.timeout_ms)
                    .await
                    .and_then(|a| match a {
                        Answer::Head(v) => Ok(v),
                        _ => Err(unexpected()),
                    }))
            }
            async fn get(
                &mut self,
                binding: String,
                key: String,
                options: wit::GetOptions,
            ) -> wasmtime::Result<Result<Option<wit::Object>, wit::Error>> {
                self.leaving(wasmkeep_wit::ways_out::S3, "get").await?;
                let timeout = options.timeout_ms;
                Ok(self
                    .connect_s3(&binding, Call::Get(key, options), timeout)
                    .await
                    .and_then(|a| match a {
                        Answer::Get(v) => Ok(v),
                        _ => Err(unexpected()),
                    }))
            }
            async fn put(
                &mut self,
                binding: String,
                key: String,
                body: Vec<u8>,
                options: wit::PutOptions,
            ) -> wasmtime::Result<Result<Option<String>, wit::Error>> {
                self.leaving(wasmkeep_wit::ways_out::S3, "put").await?;
                let timeout = options.timeout_ms;
                Ok(self
                    .connect_s3(&binding, Call::Put(key, body.into(), options), timeout)
                    .await
                    .and_then(|a| match a {
                        Answer::Put(v) => Ok(v),
                        _ => Err(unexpected()),
                    }))
            }
            async fn delete(
                &mut self,
                binding: String,
                key: String,
                options: wit::Options,
            ) -> wasmtime::Result<Result<(), wit::Error>> {
                self.leaving(wasmkeep_wit::ways_out::S3, "delete").await?;
                Ok(self
                    .connect_s3(&binding, Call::Delete(key), options.timeout_ms)
                    .await
                    .and_then(|a| match a {
                        Answer::Delete => Ok(()),
                        _ => Err(unexpected()),
                    }))
            }
            async fn list(
                &mut self,
                binding: String,
                prefix: String,
                options: wit::ListOptions,
            ) -> wasmtime::Result<Result<wit::Page, wit::Error>> {
                self.leaving(wasmkeep_wit::ways_out::S3, "list").await?;
                let timeout = options.timeout_ms;
                Ok(self
                    .connect_s3(&binding, Call::List(prefix, options), timeout)
                    .await
                    .and_then(|a| match a {
                        Answer::List(v) => Ok(v),
                        _ => Err(unexpected()),
                    }))
            }
            async fn link_download(
                &mut self,
                binding: String,
                key: String,
                options: wit::DownloadOptions,
            ) -> wasmtime::Result<Result<String, wit::Error>> {
                self.leaving(wasmkeep_wit::ways_out::S3, "link-download")
                    .await?;
                let timeout = options.timeout_ms;
                Ok(self
                    .connect_s3(&binding, Call::Download(key, options), timeout)
                    .await
                    .and_then(link))
            }
            async fn link_upload(
                &mut self,
                binding: String,
                key: String,
                options: wit::UploadOptions,
            ) -> wasmtime::Result<Result<String, wit::Error>> {
                self.leaving(wasmkeep_wit::ways_out::S3, "link-upload")
                    .await?;
                let timeout = options.timeout_ms;
                Ok(self
                    .connect_s3(&binding, Call::Upload(key, options), timeout)
                    .await
                    .and_then(link))
            }
        }
    };
}

fn unexpected() -> wit::Error {
    Failure::Unknown("unexpected S3 answer".into()).into_s3()
}
fn link(a: Answer) -> Result<String, wit::Error> {
    match a {
        Answer::Link(v) => Ok(v),
        _ => Err(unexpected()),
    }
}

methods!(crate::actor::ActorHost);
methods!(crate::front::FrontHost);
