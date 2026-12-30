//! TOML has no null. A resolved, disabled limit must survive a snapshot round trip
//! even when omission would restore a non-empty legacy default.
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub fn serialize<T: Serialize, S: Serializer>(
    value: &Option<T>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match value {
        Some(n) => n.serialize(serializer),
        None => serializer.serialize_bool(false),
    }
}

pub fn deserialize<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Switch<T> {
        Threshold(T),
        Toggle(bool),
    }
    match Option::<Switch<T>>::deserialize(d)? {
        Some(Switch::Threshold(n)) => Ok(Some(n)),
        Some(Switch::Toggle(true)) => {
            Err(serde::de::Error::custom("expected a threshold or false"))
        }
        Some(Switch::Toggle(false)) | None => Ok(None),
    }
}
