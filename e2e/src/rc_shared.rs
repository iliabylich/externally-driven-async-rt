use std::rc::Rc;

use externally_driven_async_rt::net::Shared;

pub struct RcShared;

impl Shared for RcShared {
    type Ptr<T> = Rc<T>;

    fn new<T>(value: T) -> Rc<T> {
        Rc::new(value)
    }
}
