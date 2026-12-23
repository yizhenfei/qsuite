macro_rules! section {
    ($name:ident, $section:literal, $($(#[$attr:meta])* $field:ident: $ty:ty = $value:expr $(=> |$input:ident| $valid:expr)?,)+) => {
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        pub struct $name { $( $(#[$attr])* pub $field: $ty,)* }
        impl $name {
            pub fn validate(&self) -> Result<(), &'static str> {
                $($(
                    let $input = &self.$field;
                    if !($valid) {
                        return Err(concat!($section, ".", stringify!($field)));
                    }
                )?)*
                Ok(())
            }
        }
        impl Default for $name {
            fn default() -> Self {
                Self { $($field: $value,)* }
            }
        }
    };
}

macro_rules! str_enum {
    (
        $name:ident { $($(#[$meta:meta])* $variant:ident => $label:literal),+ $(,)? },
        rename_all = $rename:literal,
        err = $err:ty,
        make_err = $make_err:expr
    ) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = $rename)]
        pub enum $name {
            $($(#[$meta])* $variant),+
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(match self {
                    $(Self::$variant => $label),+
                })
            }
        }

        impl std::str::FromStr for $name {
            type Err = $err;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                match value {
                    $($label => Ok(Self::$variant),)+
                    _ => Err(($make_err)(stringify!($name), value)),
                }
            }
        }
    };
}
