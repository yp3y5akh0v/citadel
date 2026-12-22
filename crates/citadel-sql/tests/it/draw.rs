//! Draws for the tests that make up their statements.

use rand::rngs::StdRng;
use rand::Rng;

pub trait Draw {
    /// A number below `bound`.
    fn below(&mut self, bound: usize) -> usize;

    fn one_in(&mut self, odds: usize) -> bool {
        self.below(odds) == 0
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())]
    }
}

impl Draw for StdRng {
    fn below(&mut self, bound: usize) -> usize {
        self.gen_range(0..bound)
    }
}
