use crate::{BuiltinField, CheckedFactor, FactorError, FactorSpec, check_factor};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FieldSet(BTreeSet<BuiltinField>);
impl FieldSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, field: BuiltinField) -> bool {
        self.0.insert(field)
    }

    pub fn contains(&self, field: &BuiltinField) -> bool {
        self.0.contains(field)
    }

    pub fn union(&self, other: &Self) -> Self {
        Self(&self.0 | &other.0)
    }

    pub fn difference(&self, other: &Self) -> Self {
        Self(&self.0 - &other.0)
    }

    pub fn intersection(&self, other: &Self) -> Self {
        Self(&self.0 & &other.0)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &BuiltinField> {
        self.0.iter()
    }

    pub fn tushare_fields(&self) -> Self {
        self.iter()
            .copied()
            .filter(|f| f.dataset().is_some())
            .collect()
    }

    pub fn from_factor(spec: &FactorSpec) -> Result<Self, FactorError> {
        Ok(check_factor(spec)?.fields)
    }

    pub fn from_checked(checked: &CheckedFactor) -> Self {
        checked.fields.clone()
    }

    pub fn from_batch<'a>(batch: impl IntoIterator<Item = &'a CheckedFactor>) -> Self {
        batch
            .into_iter()
            .flat_map(|f| f.fields.iter().copied())
            .collect()
    }
}

impl FromIterator<BuiltinField> for FieldSet {
    fn from_iter<T: IntoIterator<Item = BuiltinField>>(iter: T) -> Self {
        Self(iter.into_iter().collect())
    }
}
