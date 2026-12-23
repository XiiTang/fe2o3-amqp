use crate::{descriptor::PeekDescriptor, value::de::ValueType};

#[derive(Debug, Default)]
pub(crate) enum SequenceType {
    #[default]
    List,
    Array,
    TransparentVec,
}

#[derive(Debug)]
pub(crate) enum NonNativeType {
    Dec32,
    Dec64,
    Dec128,
    Symbol,
    SymbolRef,
    Timestamp,
    Uuid,
    LazyValue,
}

#[derive(Debug, Clone)]
pub enum IsArrayElement {
    False,
    FirstElement,
    OtherElement,
}

impl IsArrayElement {
    /// Whether the value writes its constructor. All elements of an array share
    /// the constructor that the first element writes.
    pub(crate) fn writes_constructor(&self) -> bool {
        !matches!(self, IsArrayElement::OtherElement)
    }

    /// Width in bytes of the size and count fields of a `list`, `map` or
    /// `array` with an encoded body of `len` bytes and `count` items, or `None`
    /// if it is too long. Zero stands for `list0`.
    ///
    /// The elements of an array share one constructor, so a compound element
    /// always uses the 32-bit width, whatever the size of its siblings.
    pub(crate) fn compound_width(&self, len: usize, count: usize, is_list: bool) -> Option<usize> {
        if len > crate::ser::U32_MAX_MINUS_4 || count > u32::MAX as usize {
            return None;
        }
        let width = match self {
            IsArrayElement::FirstElement | IsArrayElement::OtherElement => 4,
            IsArrayElement::False if is_list && len == 0 => 0,
            IsArrayElement::False
                if len <= crate::ser::U8_MAX_MINUS_1 && count <= u8::MAX as usize =>
            {
                1
            }
            IsArrayElement::False => 4,
        };
        Some(width)
    }

    /// Total encoded size of a `list`, `map` or `array` with an encoded body of
    /// `len` bytes and `count` items, or `Err(len)` if it is too long
    pub(crate) fn compound_size(
        &self,
        len: usize,
        count: usize,
        is_list: bool,
    ) -> Result<usize, usize> {
        let width = self.compound_width(len, count, is_list).ok_or(len)?;
        let constructor = usize::from(self.writes_constructor());
        Ok(constructor + 2 * width + len)
    }
}

#[derive(Debug, Clone, Default)]
pub enum EnumType {
    #[default]
    None,
    Array,
    Descriptor,
    Value,
}

/// Described type has the descriptor as the first field
#[derive(Debug)]
pub(crate) enum FieldRole {
    Descriptor,
    Fields,
}

#[derive(Debug, Clone, Default)]
#[repr(u8)]
pub enum StructEncoding {
    #[default]
    None,
    DescribedList,
    DescribedMap,
    DescribedBasic,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PeekTypeCode {
    Primitive(ValueType),
    Composite(PeekDescriptor),
}
