#[derive(Clone, Copy, Debug)]
pub(crate) enum Direction {
	Forward,
	Reverse,
}

macro_rules! unhandled {
	($msg:literal) => {
		unimplemented!($msg)
	};
}

pub(crate) use unhandled;
