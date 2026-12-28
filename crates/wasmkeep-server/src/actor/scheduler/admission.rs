//! Recheck dispatch at the target, including after mailbox and activation waits.
use super::*;
use crate::cluster::JobDispatch;

/// Immutable event context; only the service's current version is read again.
/// This can travel into the guest future, after the event limiter's own waits.
pub(in crate::actor) struct JobAdmission {
    dispatch: JobDispatch,
    service: Option<std::sync::Weak<ServiceInner>>,
    address: ActorAddress,
    class_seq: u64,
    method: hyper::Method,
    uri: hyper::Uri,
}

impl JobAdmission {
    fn version_refusal(&self) -> Option<NotNow> {
        let current = self
            .service
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .and_then(|inner| inner.job_version());
        let valid = current.is_some_and(|version| {
            version.seq == self.dispatch.sequence
                && version
                    .manifest
                    .jobs
                    .get(&self.dispatch.name)
                    .is_some_and(|job| {
                        self.method == hyper::Method::POST
                            && job.class == self.address.class()
                            && job.actor == self.address.name()
                            && job.path == self.uri.path_and_query().map_or("/", |p| p.as_str())
                            && job.supported_timeout()
                    })
        });
        (!valid).then(NotNow::job_not_sent)
    }

    pub(in crate::actor) fn refusal(&self) -> Option<NotNow> {
        self.version_refusal()
            .or_else(|| (self.class_seq != self.dispatch.sequence).then(NotNow::job_not_sent))
    }
}

impl ActorState {
    pub(in crate::actor) fn job_guard<B>(&self, req: &Request<B>) -> Option<JobAdmission> {
        Some(JobAdmission {
            dispatch: req.extensions().get::<JobDispatch>()?.clone(),
            service: self.service.get().cloned(),
            address: self.address.clone(),
            class_seq: self.class.seq,
            method: req.method().clone(),
            uri: req.uri().clone(),
        })
    }

    pub(in crate::actor) fn job_version_refusal<B>(&self, req: &Request<B>) -> Option<NotNow> {
        self.job_guard(req)
            .and_then(|check| check.version_refusal())
    }

    pub(in crate::actor) fn job_admission<B>(&self, req: &Request<B>) -> Option<NotNow> {
        self.job_guard(req).and_then(|check| check.refusal())
    }
}
