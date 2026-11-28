use crate::claimed::Claimed;

pub(crate) fn claimed_forever() -> Claimed<'static> {
    // SAFETY: `'static` never ends, and tests drop what they store with it before its memory
    // goes away.
    unsafe { Claimed::new() }
}
