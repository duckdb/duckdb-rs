use core::ops::{Index, IndexMut};

/// [`States`] is a view over the aggregate states DuckDB passes to a callback.
///
/// The same state is shared by every row of a group, so the underlying pointers may repeat.
/// Mutable access is therefore only offered one element at a time through [`IndexMut`].
#[derive(Debug)]
pub struct States<'a, T> {
    states: &'a [*mut T],
}

impl<'a, T> States<'a, T> {
    /// # Safety
    /// Pointers must be live, aligned, initialized `T`s with no external references throughout `'a`.
    pub(crate) unsafe fn new(states: &'a [*mut T]) -> Self {
        States { states }
    }

    /// The number of states in the view. This matches the number of rows or groups DuckDB supplied.
    pub fn len(&self) -> usize {
        self.states.len()
    }

    /// Whether the view is empty.
    pub fn is_empty(&self) -> bool {
        self.states.is_empty()
    }

    /// The raw state pointers backing the view.
    pub fn as_ptrs(&self) -> &'a [*mut T] {
        self.states
    }

    /// Iterates over shared references to the aggregate states.
    pub fn iter(&self) -> StatesIter<'_, T> {
        StatesIter {
            states: self.states.iter(),
        }
    }
}

impl<'a, T> Index<usize> for States<'a, T> {
    type Output = T;

    fn index(&self, index: usize) -> &Self::Output {
        // SAFETY: States::new guarantees live, aligned, initialized pointers.
        unsafe { &*self.states[index] }
    }
}

impl<'a, T> IndexMut<usize> for States<'a, T> {
    fn index_mut(&mut self, index: usize) -> &mut Self::Output {
        // SAFETY: the exclusive view borrow prevents access through repeated pointers.
        unsafe { &mut *self.states[index] }
    }
}

/// Iterates over aggregate state references.
#[derive(Debug)]
pub struct StatesIter<'a, T> {
    states: core::slice::Iter<'a, *mut T>,
}

impl<'a, T> Iterator for StatesIter<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<Self::Item> {
        // SAFETY: States::new requires each pointer to remain live during iteration.
        self.states.next().map(|&state| unsafe { &*state })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.states.size_hint()
    }
}

impl<T> DoubleEndedIterator for StatesIter<'_, T> {
    fn next_back(&mut self) -> Option<Self::Item> {
        // SAFETY: States::new requires each pointer to remain live during iteration.
        self.states.next_back().map(|&state| unsafe { &*state })
    }
}

impl<T> ExactSizeIterator for StatesIter<'_, T> {}

impl<'s, T> IntoIterator for &'s States<'_, T> {
    type Item = &'s T;
    type IntoIter = StatesIter<'s, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[inline]
pub(super) unsafe fn state_slice<'a, T>(ptr: *const T, count: usize) -> &'a [T] {
    if count == 0 || ptr.is_null() {
        &[]
    } else {
        // SAFETY: callers provide a valid state array for the callback's duration.
        unsafe { core::slice::from_raw_parts(ptr, count) }
    }
}
