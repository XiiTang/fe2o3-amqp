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

impl IsArrayElement {
    pub(crate) fn constructor(&self) -> bool {
        !matches!(self, Self::OtherElement)
    }

    // Like Proton C, select full-width compound constructors for array
    // elements, even for an empty list. No sibling can outgrow that width.
    pub(crate) fn compound(&self, len: usize, count: usize, list: bool) -> Result<usize, usize> {
        if len > crate::ser::U32_MAX_MINUS_4 || count > u32::MAX as usize {
            return Err(len);
        }
        Ok(if !matches!(self, Self::False) {
            4
        } else if list && len == 0 {
            0
        } else if len <= crate::ser::U8_MAX_MINUS_1 && count <= u8::MAX as usize {
            1
        } else {
            4
        })
    }

    pub(crate) fn compound_size(
        &self,
        len: usize,
        count: usize,
        list: bool,
    ) -> Result<usize, usize> {
        let width = self.compound(len, count, list)?;
        len.checked_add(2 * width + usize::from(self.constructor()))
            .ok_or(len)
    }
}
