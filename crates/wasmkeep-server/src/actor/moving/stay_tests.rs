use super::*;

/// A take arms the stay when it left the actor held here: answered
/// held, or refused after its acquisition (its alarm unreadable); not
/// when its lease lapsed before it ended, another node holds the actor,
/// it does not exist, or the take was refused before acquiring it.
#[test]
fn a_take_arms_the_stay_when_it_leaves_the_actor_held_here() {
    assert!(stays(&Taken::Held, true));
    assert!(!stays(&Taken::Held, false));
    assert!(stays(&Taken::Refused("reading the alarm".into()), true));
    assert!(!stays(&Taken::Refused("the bucket".into()), false));
    assert!(!stays(&Taken::HeldBy("b".into()), false));
    assert!(!stays(&Taken::NoSuchActor, false));
}
