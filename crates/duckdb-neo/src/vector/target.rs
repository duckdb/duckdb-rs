use std::borrow::Borrow;

use super::{RowWriter, WithWriter};
use crate::{
    Result,
    types::{List, Map},
};

/// One result row of a row-wise function, such as an [`AggregateTarget`](crate::aggregate::AggregateTarget)
/// or a [`ScalarTarget`](crate::scalar::ScalarTarget); a row left unwritten is NULL.
pub struct RowTarget<'a, 'w, T: WithWriter + 'w> {
    writer: &'a mut T::Writer<'w>,
    row: usize,
    written: bool,
}

impl<'a, 'w, T: WithWriter + 'w> RowTarget<'a, 'w, T> {
    /// # Safety
    /// `row` must be less than the writer's length.
    #[inline(always)]
    pub(crate) unsafe fn new(writer: &'a mut T::Writer<'w>, row: usize) -> Self {
        debug_assert!(row < writer.len());
        Self {
            writer,
            row,
            written: false,
        }
    }

    #[inline(always)]
    pub(crate) fn written(&self) -> bool {
        self.written
    }
}

impl<'w, T: WithWriter + 'w> RowTarget<'_, 'w, T> {
    /// Write the result.
    #[inline(always)]
    pub fn set(&mut self, value: &<T::Writer<'w> as RowWriter>::Value) -> Result<()> {
        // SAFETY: `new` requires the row to be in bounds.
        unsafe { self.writer.set_unchecked(self.row, value)? };
        self.written = true;
        Ok(())
    }

    /// Make the result NULL.
    #[inline(always)]
    pub fn set_null(&mut self) -> Result<()> {
        // SAFETY: as above.
        unsafe { self.writer.set_null_unchecked(self.row)? };
        self.written = true;
        Ok(())
    }

    /// Write the result; `None` writes NULL.
    #[inline(always)]
    pub fn set_option(&mut self, value: Option<&<T::Writer<'w> as RowWriter>::Value>) -> Result<()> {
        match value {
            Some(value) => self.set(value),
            None => self.set_null(),
        }
    }
}

impl<'w, T> RowTarget<'_, 'w, List<T>>
where
    T: WithWriter + for<'x> Borrow<<T::Writer<'x> as RowWriter>::Value> + 'w,
{
    /// Write the result as a `LIST` of `values`, without collecting them first; `None` is a NULL element.
    #[inline]
    pub fn set_elements<'v, I>(&mut self, values: I) -> Result<()>
    where
        I: IntoIterator<Item = Option<&'v <T::Writer<'w> as RowWriter>::Value>>,
        <T::Writer<'w> as RowWriter>::Value: 'v,
    {
        self.writer.set_elements(self.row, values)?;
        self.written = true;
        Ok(())
    }
}

impl<'w, K, V> RowTarget<'_, 'w, Map<K, V>>
where
    K: WithWriter + for<'x> Borrow<<K::Writer<'x> as RowWriter>::Value> + 'w,
    V: WithWriter + for<'x> Borrow<<V::Writer<'x> as RowWriter>::Value> + 'w,
{
    /// Write the result as a `MAP` of `entries`, without collecting them first; `None` is a NULL value.
    #[inline]
    pub fn set_entries<'v, I>(&mut self, entries: I) -> Result<()>
    where
        I: IntoIterator<
            Item = (
                &'v <K::Writer<'w> as RowWriter>::Value,
                Option<&'v <V::Writer<'w> as RowWriter>::Value>,
            ),
        >,
        <K::Writer<'w> as RowWriter>::Value: 'v,
        <V::Writer<'w> as RowWriter>::Value: 'v,
    {
        self.writer.set_entries(self.row, entries)?;
        self.written = true;
        Ok(())
    }
}

impl<'w, T: WithWriter + 'w> std::fmt::Debug for RowTarget<'_, 'w, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowTarget").field("row", &self.row).finish()
    }
}
