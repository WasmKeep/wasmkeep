//! Host-only context for a scheduled attempt, carried by an authenticated call.
use super::*;

pub(crate) const JOB_DISPATCH: &str = "x-wasmkeep-job-dispatch";
const JOB_UNSENT: &str = "job-not-sent";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct JobDispatch {
    pub(crate) sequence: u64,
    pub(crate) name: String,
}

impl JobDispatch {
    pub(crate) fn header(
        &self,
    ) -> Result<hyper::header::HeaderValue, hyper::header::InvalidHeaderValue> {
        // Names are identifiers at their origin and when decoded.
        hyper::header::HeaderValue::from_str(&format!("{} {}", self.sequence, self.name))
    }

    pub(crate) fn read(headers: &hyper::HeaderMap, tenant: &str) -> Result<Option<Self>, ()> {
        let mut values = headers.get_all(JOB_DISPATCH).iter();
        let Some(value) = values.next() else {
            return Ok(None);
        };
        if values.next().is_some() {
            return Err(());
        }
        let value = value.to_str().map_err(|_| ())?;
        let (sequence, name) = value.split_once(' ').ok_or(())?;
        let sequence = sequence.parse::<u64>().map_err(|_| ())?;
        if !wasmkeep_runtime::is_identifier(name) {
            return Err(());
        }
        let mut callers = headers.get_all(CALLER).iter();
        let caller = callers
            .next()
            .and_then(|v| v.to_str().ok())
            .and_then(decode_address)
            .ok_or(())?;
        if callers.next().is_some()
            || caller.tenant() != tenant
            || caller.class() != wasmkeep_sdk::jobs::SCHEDULER_CLASS
            || caller.name() != name
        {
            return Err(());
        }
        Ok(Some(Self {
            sequence,
            name: name.into(),
        }))
    }
}

pub(crate) fn job_not_sent() -> Response<HyperOutgoingBody> {
    let mut response = unavailable("job version changed before dispatch\n");
    response
        .headers_mut()
        .insert(OUTCOME, hyper::header::HeaderValue::from_static(JOB_UNSENT));
    response
}

pub(crate) fn is_job_not_sent<B>(response: &Response<B>) -> bool {
    response.status() == StatusCode::SERVICE_UNAVAILABLE
        && !response.headers().contains_key(SERVED_BY)
        && response
            .headers()
            .get(OUTCOME)
            .is_some_and(|v| v.as_bytes() == JOB_UNSENT.as_bytes())
}
