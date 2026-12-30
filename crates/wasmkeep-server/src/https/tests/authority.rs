//! The made-up authority, asked by the client that orders will use: that it does what a real
//! one does, and what of that is still there when a reply is lost.

use std::collections::HashMap;
use std::sync::Mutex;

use instant_acme::{
    Account, AuthorizationStatus, CertificateIdentifier, ChallengeType, Error, Identifier, Key,
    NewOrder, Order, OrderStatus, RetryPolicy,
};
use rustls::pki_types::PrivatePkcs8KeyDer;

use super::acme::{Authority, Fault, Issues, Step};
use super::*;

const NAME: &str = "shop.test";
const OFTEN: RetryPolicy = RetryPolicy::new().initial_delay(Duration::from_millis(1));

/// What `http://<name>/.well-known/acme-challenge/<token>` answers, by both.
type Web = Arc<Mutex<HashMap<(String, String), String>>>;

fn authority() -> (Authority, Web) {
    let web = Web::default();
    let of = Arc::clone(&web);
    let fetch = move |name, token| -> std::pin::Pin<Box<dyn Future<Output = _> + Send>> {
        let said = of.lock().unwrap().get(&(name, token)).cloned();
        Box::pin(std::future::ready(said))
    };
    (Authority::new(fetch), web)
}

fn new_key() -> rcgen::KeyPair {
    rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap()
}

/// The account of `key`, registered or found again.
async fn account(at: &Authority, key: &rcgen::KeyPair) -> Result<Account, Error> {
    let der = PrivatePkcs8KeyDer::from(key.serialize_der());
    let signer = Key::from_pkcs8_der(der.clone_key())?;
    let account = Account::builder_with_http(at.http());
    let account = account.create_from_key((signer, der.into()), Authority::directory());
    Ok(account.await?.0)
}

async fn new_order(of: &Account) -> Result<Order, Error> {
    let names = [Identifier::Dns(NAME.into())];
    of.new_order(&NewOrder::new(&names)).await
}

/// Puts the answers to the order's challenges where they are asked for, and has them asked.
async fn show(order: &mut Order, web: &Web) -> Result<(), Error> {
    let mut all = order.authorizations();
    while let Some(one) = all.next().await {
        let mut one = one?;
        if one.status == AuthorizationStatus::Valid {
            continue;
        }
        let name = one.identifier().to_string();
        let mut challenge = one.challenge(ChallengeType::Http01).unwrap();
        let answer = challenge.key_authorization().as_str().to_owned();
        let at = (name, challenge.token.clone());
        web.lock().unwrap().insert(at, answer);
        challenge.set_ready().await?;
    }
    Ok(())
}

fn request_of(name: &str, key: &rcgen::KeyPair) -> Vec<u8> {
    let mut params = rcgen::CertificateParams::new(vec![name.to_owned()]).unwrap();
    params.distinguished_name = rcgen::DistinguishedName::new();
    params.serialize_request(key).unwrap().der().to_vec()
}

/// What a node finds of the two when they are current for [`NAME`].
fn judged(chain: &str, key: &rcgen::KeyPair) -> Result<Loaded, String> {
    let certificate = bucket::Certificate {
        directory: Authority::directory(),
        chain: chain.to_owned(),
        key: bucket::PrivateKey::new(Zeroizing::new(key.serialize_der())),
    };
    followed::good(&certificate, NAME, u64::try_from(now()).unwrap() * 1000)
}

/// An order for [`NAME`] that is ready to be finalized.
async fn ready(of: &Account, web: &Web) -> Order {
    let mut order = new_order(of).await.unwrap();
    show(&mut order, web).await.unwrap();
    let status = order.poll_ready(&OFTEN).await.unwrap();
    assert_eq!(status, OrderStatus::Ready);
    order
}

/// A certificate for [`NAME`] and `key`.
async fn ordered(of: &Account, web: &Web, key: &rcgen::KeyPair) -> Result<String, Error> {
    let mut order = ready(of, web).await;
    order.finalize_csr(&request_of(NAME, key)).await?;
    order.poll_certificate(&OFTEN).await
}

#[tokio::test]
async fn a_certificate_is_ordered_from_end_to_end() {
    let (at, web) = authority();
    at.behave(|b| b.processing = 2);
    let account = account(&at, &new_key()).await.unwrap();
    let key = new_key();
    let chain = ordered(&account, &web, &key).await.unwrap();
    let loaded = judged(&chain, &key).unwrap();
    assert_eq!(loaded.names, [NAME]);
    assert!(!loaded.alone && loaded.key.cert.len() == 2);
    assert!(loaded.not_before < now() && now() < loaded.not_after);
    assert_eq!((at.accounts(), at.orders(), at.issued().len()), (1, 1, 1));
    for step in Step::ALL {
        let want = match step {
            Step::Renewal => 0,
            // Once until it is ready, three times until its certificate is there.
            Step::Order => 4,
            // The crate asks for one alone: each reply brings the next.
            Step::Nonce => at.asked(Step::Nonce),
            _ => 1,
        };
        assert_eq!(at.asked(step), want, "{step:?}");
    }
}

/// What the ten steps of an order rest on: what was done is there, whoever asks again.
#[tokio::test]
async fn what_was_done_is_found_again_when_its_reply_is_lost() {
    let (at, web) = authority();
    let own = new_key();
    at.fail(Step::Account, Fault::ReplyLost);
    assert!(account(&at, &own).await.is_err());
    assert_eq!(at.accounts(), 1);
    let mine = account(&at, &own).await.unwrap();
    assert_eq!((at.accounts(), at.asked(Step::Account)), (1, 2));

    // Its address was in the reply: nobody finds this one again.
    at.fail(Step::NewOrder, Fault::ReplyLost);
    assert!(new_order(&mine).await.is_err());
    assert_eq!(at.orders(), 1);

    let mut order = new_order(&mine).await.unwrap();
    let address = order.url().to_owned();
    at.fail(Step::Challenge, Fault::ReplyLost);
    assert!(show(&mut order, &web).await.is_err());
    // By its address, after a restart too: another client, the same key.
    let mine = account(&at, &own).await.unwrap();
    let mut order = mine.order(address.clone()).await.unwrap();
    assert_eq!(order.state().status, OrderStatus::Ready);

    let key = new_key();
    at.fail(Step::Finalize, Fault::ReplyLost);
    let asked = order.finalize_csr(&request_of(NAME, &key)).await;
    assert!(asked.is_err());
    at.fail(Step::Certificate, Fault::ReplyLost);
    let mut order = mine.order(address.clone()).await.unwrap();
    assert!(order.certificate().await.is_err());
    let mut order = mine.order(address).await.unwrap();
    let chain = order.certificate().await.unwrap().unwrap();
    judged(&chain, &key).unwrap();
    assert_eq!((at.issued().len(), at.failed_checks()), (1, 0));
    // An order is finalized once.
    let again = order.finalize_csr(&request_of(NAME, &key)).await;
    assert!(again.unwrap_err().to_string().contains("orderNotReady"));
}

#[tokio::test]
async fn a_step_that_is_refused_does_nothing() {
    for step in Step::ALL {
        let (at, web) = authority();
        at.fail(step, Fault::Refused("rateLimited"));
        let run = async {
            let mine = account(&at, &new_key()).await?;
            let mut order = new_order(&mine).await?;
            show(&mut order, &web).await?;
            order.poll_ready(&OFTEN).await?;
            order.finalize_csr(&request_of(NAME, &new_key())).await?;
            order.poll_certificate(&OFTEN).await?;
            let id = at.issued()[0].id.clone();
            let (key, serial) = id.split_once('.').unwrap();
            let id = CertificateIdentifier {
                authority_key_identifier: key.into(),
                serial: serial.into(),
            };
            mine.renewal_info(&id).await.map(drop)
        };
        let error = run.await.unwrap_err().to_string();
        // The client does not pass on what these say.
        let unread = matches!(step, Step::Directory | Step::Nonce | Step::Renewal);
        assert!(unread || error.contains("rateLimited"), "{step:?}: {error}");
        assert_eq!(at.accounts(), usize::from(step > Step::Account), "{step:?}");
        assert_eq!(at.orders(), usize::from(step > Step::NewOrder), "{step:?}");
        assert_eq!(at.issued().len(), usize::from(step > Step::Finalize));
        assert_eq!(at.failed_checks(), 0);
    }
}

/// A nonce that is not good any more is the client's to replace.
#[tokio::test]
async fn an_old_nonce_is_asked_for_anew() {
    let (at, _) = authority();
    at.fail(Step::Account, Fault::Refused("badNonce"));
    account(&at, &new_key()).await.unwrap();
    assert_eq!((at.asked(Step::Account), at.accounts()), (2, 1));
}

#[tokio::test(start_paused = true)]
async fn a_request_without_an_answer_waits_for_ever() {
    let (at, _) = authority();
    at.fail(Step::Account, Fault::Silence);
    let key = new_key();
    let asked = tokio::time::timeout(Duration::from_secs(3_600), account(&at, &key));
    assert!(asked.await.is_err());
    assert_eq!(at.accounts(), 1);
}

#[tokio::test]
async fn a_name_whose_answer_is_not_there_fails_its_check() {
    let (at, web) = authority();
    let mine = account(&at, &new_key()).await.unwrap();
    // Of another account.
    let other = account(&at, &new_key()).await.unwrap();
    for said in [None, Some(other.key_thumbprint())] {
        let mut order = new_order(&mine).await.unwrap();
        let mut all = order.authorizations();
        let mut one = all.next().await.unwrap().unwrap();
        let mut challenge = one.challenge(ChallengeType::Http01).unwrap();
        let token = challenge.token.clone();
        if let Some(said) = said {
            let answer = format!("{token}.{said}");
            web.lock().unwrap().insert((NAME.into(), token), answer);
        }
        challenge.set_ready().await.unwrap();
        assert!(order.poll_ready(&OFTEN).await.is_err());
        assert_eq!(order.state().status, OrderStatus::Invalid);
        let key = new_key();
        assert!(order.finalize_csr(&request_of(NAME, &key)).await.is_err());
    }
    assert_eq!((at.failed_checks(), at.issued().len()), (2, 0));
}

/// The second order of a name has no challenge to answer, at an authority that remembers.
#[tokio::test]
async fn a_name_that_was_shown_is_remembered() {
    for remembers in [true, false] {
        let (at, web) = authority();
        at.behave(|b| b.remembers = remembers);
        let mine = account(&at, &new_key()).await.unwrap();
        ordered(&mine, &web, &new_key()).await.unwrap();
        let mut order = new_order(&mine).await.unwrap();
        let ready = order.state().status == OrderStatus::Ready;
        assert_eq!(ready, remembers);
        // Of that account alone.
        let other = account(&at, &new_key()).await.unwrap();
        let mut order = new_order(&other).await.unwrap();
        assert_eq!(order.state().status, OrderStatus::Pending);
        // Which does not see the orders of the first.
        let url = format!("{}/0", order.url().rsplit_once('/').unwrap().0);
        assert!(other.order(url).await.is_err());
    }
}

#[tokio::test]
async fn it_issues_what_must_not_be_taken_when_told_to() {
    let (at, web) = authority();
    let mine = account(&at, &new_key()).await.unwrap();
    for issues in [
        Issues::OtherKey,
        Issues::OtherName,
        Issues::Expired,
        Issues::HalfOfIt,
    ] {
        at.behave(|b| b.issues = issues);
        let key = new_key();
        let chain = ordered(&mine, &web, &key).await.unwrap();
        let why = judged(&chain, &key).unwrap_err();
        let want = match issues {
            Issues::OtherKey => "not the key of",
            Issues::HalfOfIt => "not whole",
            Issues::OtherName => "not for shop.test",
            Issues::Expired => "it has expired",
            Issues::Good => unreachable!(),
        };
        assert!(why.contains(want), "{issues:?}: {why}");
    }
    // A request for a name that was not ordered.
    let mut order = ready(&mine, &web).await;
    let request = request_of("other.test", &new_key());
    let refused = order.finalize_csr(&request).await.unwrap_err();
    assert!(refused.to_string().contains("badCSR"));
    assert_eq!(at.issued().len(), 4);
}

#[tokio::test]
async fn it_says_when_to_renew_and_which_was_replaced() {
    let (at, web) = authority();
    let mine = account(&at, &new_key()).await.unwrap();
    ordered(&mine, &web, &new_key()).await.unwrap();
    let id = at.issued()[0].id.clone();
    let (key, serial) = id.split_once('.').unwrap();
    let id = CertificateIdentifier {
        authority_key_identifier: key.into(),
        serial: serial.into(),
    };
    at.behave(|b| b.window = (1_803_902_400, 1_803_988_800));
    let (said, again) = mine.renewal_info(&id).await.unwrap();
    let window = said.suggested_window;
    let window = (window.start.unix_timestamp(), window.end.unix_timestamp());
    assert_eq!(window, (1_803_902_400, 1_803_988_800));
    assert!(again > Duration::from_secs(6 * 3_600 - 60));
    // The client takes an answer that does not say when to ask again for none.
    at.behave(|b| b.retry_after = None);
    assert!(mine.renewal_info(&id).await.is_err());

    let names = [Identifier::Dns(NAME.into())];
    let order = || NewOrder::new(&names).replaces(id.clone());
    let mut first = mine.new_order(&order()).await.unwrap();
    let request = request_of(NAME, &new_key());
    first.finalize_csr(&request).await.unwrap();
    assert_eq!(at.issued()[1].replaces, Some(id.to_string()));
    // Once.
    let second = mine.new_order(&order()).await.map(drop);
    assert!(second.unwrap_err().to_string().contains("alreadyReplaced"));
}
